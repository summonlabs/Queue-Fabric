// Queue Fabric - vendor-neutral queue lifecycle and occupancy governance runtime.
// Copyright 2026 Summon Software Labs.
// SPDX-License-Identifier: Apache-2.0
// The journal uses the C stdio surface deliberately: it is the only portable
// way to guarantee flush plus commit semantics on a file descriptor.
#ifdef _MSC_VER
#define _CRT_SECURE_NO_WARNINGS
#endif
#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "qf/bytes.hpp"
#include "qf/hash.hpp"
#include "qf/journal.hpp"
#include "qf/version.hpp"

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>

#include <fcntl.h>
#include <io.h>
#include <share.h>
#include <sys/stat.h>
#else
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace qf {

namespace {

constexpr std::uint32_t kJournalMagic = 0x314A4651u;  // "QFJ1"
constexpr std::size_t kHeaderBytes = 40;
constexpr std::size_t kRecordPrefixBytes = 10;

bool sync_stream(std::FILE* file) noexcept {
  if (std::fflush(file) != 0) {
    return false;
  }
#ifdef _WIN32
  return _commit(_fileno(file)) == 0;
#else
  int result = 0;
  do {
    result = ::fsync(::fileno(file));
  } while (result != 0 && errno == EINTR);
  return result == 0;
#endif
}

bool seek_stream(std::FILE* file, std::uint64_t position) noexcept {
  // `long` has 32 bits on Windows, the journal may be larger than that.
#ifdef _WIN32
  return _fseeki64(file, static_cast<long long>(position), SEEK_SET) == 0;
#else
  return ::fseeko(file, static_cast<off_t>(position), SEEK_SET) == 0;
#endif
}

bool size_stream(std::FILE* file, std::uint64_t& size) noexcept {
#ifdef _WIN32
  const long long end = _fseeki64(file, 0, SEEK_END) == 0 ? _ftelli64(file) : -1;
#else
  const off_t end = ::fseeko(file, 0, SEEK_END) == 0 ? ::ftello(file) : static_cast<off_t>(-1);
#endif
  if (end < 0) {
    return false;
  }
  size = static_cast<std::uint64_t>(end);
  return true;
}

bool truncate_stream(std::FILE* file, std::uint64_t size) noexcept {
#ifdef _WIN32
  return _chsize_s(_fileno(file), static_cast<long long>(size)) == 0;
#else
  int result = 0;
  do {
    result = ::ftruncate(::fileno(file), static_cast<off_t>(size));
  } while (result != 0 && errno == EINTR);
  return result == 0;
#endif
}

enum class OpenMode { existing, create_new, scratch };
enum class OpenResult { opened, missing, exists, in_use, failed };

/// Opens a journal file for this owner alone: other processes may read it, but
/// a second writer is refused, because two writers would overwrite each other's
/// acknowledged records. Writes are not buffered in the process, so a refused
/// record cannot reach the file later.
std::FILE* open_exclusive(const std::filesystem::path& path, OpenMode mode, OpenResult& result) {
  result = OpenResult::failed;
#ifdef _WIN32
  int flags = _O_RDWR | _O_BINARY | _O_NOINHERIT;
  if (mode == OpenMode::create_new) {
    flags |= _O_CREAT | _O_EXCL;
  } else if (mode == OpenMode::scratch) {
    flags |= _O_CREAT | _O_TRUNC;
  }
  int descriptor = -1;
  const errno_t error = _wsopen_s(&descriptor, path.c_str(), flags, _SH_DENYWR, _S_IREAD | _S_IWRITE);
  const unsigned long code = _doserrno;
  if (error != 0 || descriptor < 0) {
    if (error == ENOENT) {
      result = OpenResult::missing;
    } else if (error == EEXIST) {
      result = OpenResult::exists;
    } else if (code == ERROR_SHARING_VIOLATION || code == ERROR_LOCK_VIOLATION) {
      result = OpenResult::in_use;
    } else if (code == ERROR_ACCESS_DENIED) {
      // A file that is being deleted answers like this for a moment; a folder
      // or a read-only file does so for good.
      const DWORD attributes = ::GetFileAttributesW(path.c_str());
      if (attributes == INVALID_FILE_ATTRIBUTES ||
          (attributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_READONLY)) == 0) {
        result = OpenResult::in_use;
      }
    }
    return nullptr;
  }
  std::FILE* file = _fdopen(descriptor, "r+b");
  if (file == nullptr) {
    _close(descriptor);
    return nullptr;
  }
#else
  int flags = O_RDWR | O_CLOEXEC;
  if (mode == OpenMode::create_new) {
    flags |= O_CREAT | O_EXCL;
  } else if (mode == OpenMode::scratch) {
    flags |= O_CREAT | O_TRUNC;
  }
  int descriptor = -1;
  do {
    descriptor = ::open(path.c_str(), flags, 0666);
  } while (descriptor < 0 && errno == EINTR);
  if (descriptor < 0) {
    if (errno == ENOENT) {
      result = OpenResult::missing;
    } else if (errno == EEXIST) {
      result = OpenResult::exists;
    }
    return nullptr;
  }
  if (::flock(descriptor, LOCK_EX | LOCK_NB) != 0) {
    if (errno == EWOULDBLOCK || errno == EINTR) {
      result = OpenResult::in_use;
    }
    ::close(descriptor);
    return nullptr;
  }
  // The name may point to another file by now (a compaction replaced it).
  struct stat held {};
  struct stat named {};
  if (::fstat(descriptor, &held) != 0 || ::stat(path.c_str(), &named) != 0 || held.st_ino != named.st_ino ||
      held.st_dev != named.st_dev) {
    result = OpenResult::in_use;
    ::close(descriptor);
    return nullptr;
  }
  std::FILE* file = ::fdopen(descriptor, "r+b");
  if (file == nullptr) {
    ::close(descriptor);
    return nullptr;
  }
#endif
  std::setvbuf(file, nullptr, _IONBF, 0);
  result = OpenResult::opened;
  return file;
}

/// Opens an existing journal, or creates it when, and only when, there is none.
/// A file that is in use for a moment (a scanner, the previous process that is
/// just ending) is waited for, for about 2 s.
std::FILE* open_journal(const std::filesystem::path& path, bool may_create, bool& created, OpenResult& result) {
  created = false;
  for (int attempt = 0;; ++attempt) {
    std::FILE* file = open_exclusive(path, OpenMode::existing, result);
    if (file == nullptr && result == OpenResult::missing && may_create) {
      const auto parent = path.parent_path();
      if (!parent.empty()) {
        std::error_code error;
        std::filesystem::create_directories(parent, error);
      }
      file = open_exclusive(path, OpenMode::create_new, result);
      created = file != nullptr;
    }
    const bool transient = result == OpenResult::in_use || result == OpenResult::exists;
    if (file != nullptr || !transient || attempt >= 100) {
      return file;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
}

#ifndef _WIN32
/// A new or renamed file is durable only once its directory entry is.
bool sync_directory_of(const std::filesystem::path& path) noexcept {
  const auto parent = path.parent_path();
  const int descriptor = ::open(parent.empty() ? "." : parent.c_str(), O_RDONLY | O_CLOEXEC);
  if (descriptor < 0) {
    return false;
  }
  int result = 0;
  do {
    result = ::fsync(descriptor);
  } while (result != 0 && errno == EINTR);
  const bool synced = result == 0 || errno == EINVAL;
  ::close(descriptor);
  return synced;
}
#endif

void put_u16_at(std::uint8_t* out, std::uint16_t value) noexcept {
  out[0] = static_cast<std::uint8_t>(value & 0xFFu);
  out[1] = static_cast<std::uint8_t>((value >> 8) & 0xFFu);
}

void put_u32_at(std::uint8_t* out, std::uint32_t value) noexcept {
  for (int i = 0; i < 4; ++i) {
    out[i] = static_cast<std::uint8_t>((value >> (8 * i)) & 0xFFu);
  }
}

void put_u64_at(std::uint8_t* out, std::uint64_t value) noexcept {
  for (int i = 0; i < 8; ++i) {
    out[i] = static_cast<std::uint8_t>((value >> (8 * i)) & 0xFFu);
  }
}

std::uint16_t get_u16_at(const std::uint8_t* in) noexcept {
  return static_cast<std::uint16_t>(static_cast<std::uint16_t>(in[0]) | (static_cast<std::uint16_t>(in[1]) << 8));
}

std::uint32_t get_u32_at(const std::uint8_t* in) noexcept {
  std::uint32_t value = 0;
  for (int i = 0; i < 4; ++i) {
    value |= static_cast<std::uint32_t>(in[i]) << (8 * i);
  }
  return value;
}

std::uint64_t get_u64_at(const std::uint8_t* in) noexcept {
  std::uint64_t value = 0;
  for (int i = 0; i < 8; ++i) {
    value |= static_cast<std::uint64_t>(in[i]) << (8 * i);
  }
  return value;
}

void encode_header(std::uint8_t* out, const BootId& boot, Epoch epoch) noexcept {
  put_u32_at(out, kJournalMagic);
  put_u16_at(out + 4, kDurableFormatVersion);
  put_u16_at(out + 6, 0);
  put_u64_at(out + 8, boot.hi);
  put_u64_at(out + 16, boot.lo);
  put_u64_at(out + 24, epoch.value());
  put_u32_at(out + 32, crc32c(out, 32));
  put_u32_at(out + 36, 0);
}

/// Appends one encoded record to a buffer.
void put_record(std::vector<std::uint8_t>& buffer, JournalRecordType type, std::span<const std::byte> payload) {
  std::array<std::uint8_t, kRecordPrefixBytes> prefix{};
  std::uint8_t* const out = prefix.data();
  put_u16_at(out, static_cast<std::uint16_t>(type));
  put_u32_at(out + 2, static_cast<std::uint32_t>(payload.size()));
  std::uint32_t crc = crc32c(out, 6);
  crc = crc32c_extend(crc, payload.data(), payload.size());
  put_u32_at(out + 6, crc);
  buffer.insert(buffer.end(), prefix.begin(), prefix.end());
  const auto* first = reinterpret_cast<const std::uint8_t*>(payload.data());
  buffer.insert(buffer.end(), first, first + payload.size());
}

bool known_record_type(std::uint16_t type) noexcept {
  return type >= static_cast<std::uint16_t>(JournalRecordType::resource_state) &&
         type <= static_cast<std::uint16_t>(JournalRecordType::noop);
}

/// True when a complete record with a matching checksum starts at `at`. The
/// runtime maximum decides, not the configured one: an intact record above the
/// configured bound is not a torn write.
bool intact_record_at(const std::vector<std::uint8_t>& raw, std::size_t at, std::size_t& payload_len) noexcept {
  if (raw.size() - at < kRecordPrefixBytes) {
    return false;
  }
  const std::uint32_t length = get_u32_at(raw.data() + at + 2);
  if (length > limits::kMaxJournalRecordBytes || raw.size() - at - kRecordPrefixBytes < length) {
    return false;
  }
  payload_len = length;
  return crc32c_extend(crc32c(raw.data() + at, 6), raw.data() + at + kRecordPrefixBytes, length) ==
         get_u32_at(raw.data() + at + 6);
}

}  // namespace

struct FileJournal::Impl {
  JournalConfig config{};
  std::FILE* file{nullptr};
  std::vector<JournalRecord> records{};
  RecoveryReport report{};
  BootId header_boot{};
  Epoch header_epoch{};
  std::uint64_t bytes_written{0};   ///< End of the last record: the next one goes here.
  std::uint64_t file_bytes{0};      ///< File size; larger while a torn or refused tail waits for its removal.
  std::uint64_t synced_bytes{0};    ///< Everything before this position is durable and acknowledged.
  std::size_t synced_records{0};
  bool open{false};

  /// Removes what stands behind the last record. Until that has reached the
  /// device no further record is accepted.
  bool cut_tail() noexcept {
    if (file_bytes == bytes_written) {
      return true;
    }
    if (!truncate_stream(file, bytes_written) || !sync_stream(file)) {
      return false;
    }
    file_bytes = bytes_written;
    return true;
  }

  /// Takes back every record that is not durable yet.
  void withdraw() noexcept {
    if (bytes_written == synced_bytes && file_bytes == bytes_written) {
      return;
    }
    file_bytes = std::max(file_bytes, bytes_written);
    records.erase(records.begin() + static_cast<std::ptrdiff_t>(std::min(synced_records, records.size())), records.end());
    bytes_written = synced_bytes;
    cut_tail();
  }

  /// A store that is refused is also closed: nothing may append to it or
  /// replace it afterwards.
  Status refuse(Status status, const char* note) {
    report.status = status;
    if (note != nullptr) {
      report.note(note);
    }
    if (file != nullptr) {
      std::fclose(file);
      file = nullptr;
    }
    open = false;
    return status;
  }
};

FileJournal::FileJournal(JournalConfig config) : impl_(new Impl()) {
  impl_->config = std::move(config);
  impl_->config.max_file_bytes = std::min(impl_->config.max_file_bytes, limits::kMaxJournalFileBytes);
}

FileJournal::~FileJournal() {
  close();
  delete impl_;
}

std::span<const JournalRecord> FileJournal::records() const noexcept { return impl_->records; }
const RecoveryReport& FileJournal::recovery() const noexcept { return impl_->report; }

std::string FileJournal::describe() const {
  std::string out = "file journal at ";
  out += impl_->config.path;
  out += " records=";
  out += std::to_string(impl_->records.size());
  out += " records_total=";
  out += std::to_string(impl_->report.records_total);
  return out;
}

Status FileJournal::open() {
  close();
  impl_->records.clear();
  impl_->report = RecoveryReport{};
  impl_->header_boot = BootId{};
  impl_->header_epoch = Epoch{};
  impl_->bytes_written = 0;
  impl_->file_bytes = 0;
  impl_->synced_bytes = 0;
  impl_->synced_records = 0;

  if (impl_->config.path.empty()) {
    return Status{Code::invalid_argument, "journal path is empty"};
  }
  if (impl_->config.max_record_bytes > limits::kMaxJournalRecordBytes) {
    return Status{Code::out_of_range, "journal record bound exceeds the runtime maximum"};
  }

  const std::filesystem::path path(impl_->config.path);
  bool created = false;
  OpenResult result = OpenResult::failed;
  impl_->file = open_journal(path, true, created, result);
  if (impl_->file == nullptr) {
    if (result == OpenResult::in_use) {
      impl_->report.journal_present = true;
      return impl_->refuse(Status{Code::busy, "journal is in use by another fabric or program"}, nullptr);
    }
    return impl_->refuse(Status{Code::internal, "cannot open journal file"}, nullptr);
  }
  impl_->report.journal_present = true;

  std::uint64_t size = 0;
  if (!size_stream(impl_->file, size)) {
    return impl_->refuse(Status{Code::internal, "cannot size journal file"}, nullptr);
  }
  if (size > impl_->config.max_file_bytes || !std::in_range<std::size_t>(size)) {
    return impl_->refuse(Status{Code::integrity_failure, "journal exceeds the configured maximum size"},
                         "journal file exceeds configured maximum; refusing to load");
  }

  // Fresh file: write an empty header so the file is always self-describing.
  if (size == 0) {
    std::uint8_t header[kHeaderBytes];
    encode_header(header, BootId{}, Epoch{});
    if (!seek_stream(impl_->file, 0) || std::fwrite(header, 1, kHeaderBytes, impl_->file) != kHeaderBytes) {
      return impl_->refuse(Status{Code::internal, "cannot write journal header"}, nullptr);
    }
    if (!sync_stream(impl_->file)) {
      return impl_->refuse(Status{Code::not_durable, "cannot flush journal header"}, nullptr);
    }
#ifndef _WIN32
    if (created && !sync_directory_of(path)) {
      return impl_->refuse(Status{Code::not_durable, "cannot flush journal directory"}, nullptr);
    }
#endif
    impl_->bytes_written = kHeaderBytes;
    impl_->file_bytes = kHeaderBytes;
    impl_->synced_bytes = kHeaderBytes;
    impl_->report.header_valid = true;
    impl_->report.format_version = kDurableFormatVersion;
    impl_->report.records_usable = 0;
    impl_->open = true;
    return Status{};
  }
  if (size < kHeaderBytes) {
    return impl_->refuse(Status{Code::integrity_failure, "journal header is truncated"},
                         "journal shorter than a header; refusing to load");
  }

  std::vector<std::uint8_t> raw(static_cast<std::size_t>(size));
  if (!seek_stream(impl_->file, 0) || std::fread(raw.data(), 1, raw.size(), impl_->file) != raw.size()) {
    return impl_->refuse(Status{Code::internal, "cannot read journal file"}, nullptr);
  }

  if (get_u32_at(raw.data()) != kJournalMagic) {
    return impl_->refuse(Status{Code::integrity_failure, "journal magic mismatch"},
                         "journal magic mismatch; refusing to load");
  }
  const std::uint16_t version = get_u16_at(raw.data() + 4);
  impl_->report.format_version = version;
  if (version != kDurableFormatVersion) {
    return impl_->refuse(Status{Code::unsupported, "unsupported durable format version"},
                         "durable format version is not supported by this build");
  }
  if (get_u32_at(raw.data() + 32) != crc32c(raw.data(), 32)) {
    return impl_->refuse(Status{Code::integrity_failure, "journal header checksum mismatch"},
                         "journal header checksum mismatch; refusing to load");
  }
  impl_->header_boot = BootId{get_u64_at(raw.data() + 8), get_u64_at(raw.data() + 16)};
  impl_->header_epoch = Epoch::from_value(get_u64_at(raw.data() + 24));
  impl_->report.header_valid = true;
  impl_->report.previous_boot_known = impl_->header_boot.valid();
  impl_->report.previous_boot = impl_->header_boot;
  impl_->report.previous_epoch = impl_->header_epoch;

  std::size_t cursor = kHeaderBytes;
  Status refusal{};
  const char* reason = nullptr;
  while (cursor < raw.size()) {
    ++impl_->report.records_total;
    std::size_t payload_len = 0;
    if (!intact_record_at(raw, cursor, payload_len)) {
      // A torn write is the end of the file. When an intact record stands
      // anywhere behind the damage, the damage is inside the file, whatever
      // field it hit (a damaged length hides where the next record starts).
      bool followed = false;
      for (std::size_t at = cursor + 1; raw.size() - at >= kRecordPrefixBytes; ++at) {
        std::size_t ignored = 0;
        if (known_record_type(get_u16_at(raw.data() + at)) && intact_record_at(raw, at, ignored)) {
          followed = true;
          break;
        }
      }
      if (followed) {
        impl_->report.records_corrupt += 1;
        refusal = Status{Code::integrity_failure, "corrupt record followed by further valid records"};
        reason = "mid-file corruption detected; recovery refuses to skip records";
      } else {
        impl_->report.records_truncated += 1;
        impl_->report.bytes_truncated += raw.size() - cursor;
      }
      break;
    }
    if (payload_len > impl_->config.max_record_bytes) {
      refusal = Status{Code::integrity_failure, "journal record exceeds the configured maximum size"};
      reason = "journal record exceeds configured maximum; refusing to load";
      break;
    }
    const std::uint16_t type = get_u16_at(raw.data() + cursor);
    if (!known_record_type(type)) {
      refusal = Status{Code::unsupported, "journal record type is not known to this build"};
      reason = "journal record type is not known to this build; refusing to load";
      break;
    }
    JournalRecord record{};
    record.type = static_cast<JournalRecordType>(type);
    record.payload.assign(reinterpret_cast<const std::byte*>(raw.data() + cursor + kRecordPrefixBytes),
                          reinterpret_cast<const std::byte*>(raw.data() + cursor + kRecordPrefixBytes + payload_len));
    impl_->records.push_back(std::move(record));
    cursor += kRecordPrefixBytes + payload_len;
  }

  impl_->report.records_usable = impl_->records.size();
  if (!refusal.ok()) {
    return impl_->refuse(refusal, reason);
  }
  impl_->bytes_written = cursor;
  impl_->file_bytes = size;
  impl_->synced_bytes = cursor;
  impl_->synced_records = impl_->records.size();
  impl_->open = true;
  if (impl_->report.records_truncated > 0) {
    impl_->report.note("torn write detected at journal tail; valid prefix retained");
  }
  return Status{};
}

Status FileJournal::append(JournalRecordType type, std::span<const std::byte> payload) {
  if (!impl_->open || impl_->file == nullptr) {
    return Status{Code::not_durable, "journal is not open"};
  }
  if (payload.empty() && type != JournalRecordType::noop) {
    return Status{Code::capacity_exceeded, "state does not fit into one durable record"};
  }
  if (payload.size() > impl_->config.max_record_bytes) {
    return Status{Code::capacity_exceeded, "record exceeds configured maximum size"};
  }
  const std::uint64_t projected = impl_->bytes_written + kRecordPrefixBytes + payload.size();
  if (projected > impl_->config.max_file_bytes) {
    return Status{Code::capacity_exceeded, "journal file would exceed configured maximum size"};
  }
  if (!impl_->cut_tail()) {
    return Status{Code::not_durable, "an earlier torn or refused record cannot be removed"};
  }

  std::vector<std::uint8_t> raw;
  raw.reserve(kRecordPrefixBytes + payload.size());
  put_record(raw, type, payload);
  JournalRecord record{};
  record.type = type;
  record.payload.assign(payload.begin(), payload.end());
  impl_->records.push_back(std::move(record));
  if (!seek_stream(impl_->file, impl_->bytes_written) ||
      std::fwrite(raw.data(), 1, raw.size(), impl_->file) != raw.size()) {
    // Part of the record may be in the file.
    impl_->records.pop_back();
    impl_->file_bytes = projected;
    std::clearerr(impl_->file);
    impl_->cut_tail();
    return Status{Code::not_durable, "cannot append journal record"};
  }
  impl_->bytes_written = projected;
  impl_->file_bytes = projected;
  return Status{};
}

Status FileJournal::sync() {
  if (!impl_->open || impl_->file == nullptr) {
    return Status{Code::not_durable, "journal is not open"};
  }
  const bool flushed =
      impl_->cut_tail() && (impl_->config.sync_on_commit ? sync_stream(impl_->file) : std::fflush(impl_->file) == 0);
  if (!flushed) {
    // The caller refuses the operation, so a restart must not find it.
    std::clearerr(impl_->file);
    impl_->withdraw();
    return Status{Code::not_durable, impl_->config.sync_on_commit ? "fsync failed" : "flush failed"};
  }
  impl_->synced_bytes = impl_->bytes_written;
  impl_->synced_records = impl_->records.size();
  return Status{};
}

void FileJournal::discard_unsynced() noexcept {
  if (impl_->open && impl_->file != nullptr) {
    impl_->withdraw();
  }
}

Status FileJournal::write_header(const BootId& boot, Epoch epoch) {
  if (!impl_->open || impl_->file == nullptr) {
    return Status{Code::not_durable, "journal is not open"};
  }
  std::uint8_t header[kHeaderBytes];
  encode_header(header, boot, epoch);
  if (!seek_stream(impl_->file, 0)) {
    return Status{Code::internal, "cannot seek journal header"};
  }
  if (std::fwrite(header, 1, kHeaderBytes, impl_->file) != kHeaderBytes) {
    std::clearerr(impl_->file);
    return Status{Code::not_durable, "cannot write journal header"};
  }
  impl_->header_boot = boot;
  impl_->header_epoch = epoch;
  return Status{};
}

Status FileJournal::truncate_to_valid_prefix() {
  if (!impl_->open || impl_->file == nullptr) {
    return Status{Code::not_durable, "journal is not open"};
  }
  return impl_->cut_tail() ? Status{} : Status{Code::not_durable, "cannot truncate journal tail"};
}

Status FileJournal::rewrite(std::span<const JournalRecord> records) {
  if (!impl_->open || impl_->file == nullptr) {
    return Status{Code::not_durable, "journal is not open"};
  }
  const std::filesystem::path path(impl_->config.path);
  std::filesystem::path temp_path = path;
  temp_path += ".tmp";
  OpenResult result = OpenResult::failed;
  std::FILE* temp = open_exclusive(temp_path, OpenMode::scratch, result);
  if (temp == nullptr) {
    return Status{Code::internal, "cannot create compaction target"};
  }

  std::uint8_t header[kHeaderBytes];
  encode_header(header, impl_->header_boot, impl_->header_epoch);
  // One buffer for many records: the streams themselves do not buffer.
  std::vector<std::uint8_t> buffer(header, header + kHeaderBytes);
  bool ok = true;
  std::uint64_t written = kHeaderBytes;
  const auto flush_buffer = [&buffer, temp] {
    const bool done = buffer.empty() || std::fwrite(buffer.data(), 1, buffer.size(), temp) == buffer.size();
    buffer.clear();
    return done;
  };
  for (const auto& record : records) {
    // A record without content is state that did not fit; it must not replace
    // the record that still holds it.
    if (record.payload.size() > impl_->config.max_record_bytes ||
        (record.payload.empty() && record.type != JournalRecordType::noop)) {
      ok = false;
      break;
    }
    put_record(buffer, record.type, record.payload);
    written += kRecordPrefixBytes + record.payload.size();
    if (written > impl_->config.max_file_bytes || (buffer.size() >= (1u << 20) && !flush_buffer())) {
      ok = false;
      break;
    }
  }
  ok = ok && flush_buffer() && sync_stream(temp);
  std::error_code remove_error;
  if (!ok) {
    std::fclose(temp);
    std::filesystem::remove(temp_path, remove_error);
    return Status{Code::not_durable, "compaction failed; original journal retained"};
  }

#ifdef _WIN32
  // Close the live handle, swap the file atomically, reopen.
  std::fclose(temp);
  std::fclose(impl_->file);
  impl_->file = nullptr;
  // While a reader has the journal open (an inspection, an antivirus or
  // indexing scan) the replacing rename fails on Windows until the reader
  // closes the file, so it is retried for a bounded time (about 2 s) instead
  // of failing the compaction. A directory in the way is not transient and
  // fails at once. The rename returns once it is on the device: records that
  // are acknowledged later stand in the new file only.
  bool replaced = false;
  for (int attempt = 0;; ++attempt) {
    replaced = ::MoveFileExW(temp_path.c_str(), path.c_str(), MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH) != 0;
    const unsigned long code = ::GetLastError();
    std::error_code kind;
    const bool transient =
        (code == ERROR_ACCESS_DENIED || code == ERROR_SHARING_VIOLATION || code == ERROR_LOCK_VIOLATION) &&
        !std::filesystem::is_directory(path, kind);
    if (replaced || !transient || attempt >= 100) {
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  if (!replaced) {
    std::filesystem::remove(temp_path, remove_error);
  }
  bool created = false;
  impl_->file = open_journal(path, false, created, result);
  if (impl_->file == nullptr) {
    impl_->open = false;
    return Status{Code::not_durable, replaced ? "cannot reopen compacted journal" : "cannot reopen journal"};
  }
  if (!replaced) {
    return Status{Code::internal, "atomic journal replacement failed"};
  }
#else
  if (::rename(temp_path.c_str(), path.c_str()) != 0) {
    std::fclose(temp);
    std::filesystem::remove(temp_path, remove_error);
    return Status{Code::internal, "atomic journal replacement failed"};
  }
  // The new file is already open and locked: no other writer can get between.
  std::fclose(impl_->file);
  impl_->file = temp;
#endif
  impl_->records.assign(records.begin(), records.end());
  impl_->bytes_written = written;
  impl_->file_bytes = written;
  impl_->synced_bytes = written;
  impl_->synced_records = impl_->records.size();
  impl_->report.records_usable = records.size();
  impl_->report.records_truncated = 0;
  impl_->report.records_corrupt = 0;
  impl_->report.bytes_truncated = 0;
#ifndef _WIN32
  if (!sync_directory_of(path)) {
    return Status{Code::not_durable, "compacted journal is not durable yet"};
  }
#endif
  return Status{};
}

void FileJournal::close() noexcept {
  if (impl_->file != nullptr) {
    if (impl_->open) {
      impl_->cut_tail();
    }
    std::fclose(impl_->file);
    impl_->file = nullptr;
  }
  impl_->open = false;
}

}  // namespace qf
