// Layout-compatible declarations of the libwebrtc frame crypto interfaces.
//
// The WebRTC binary distribution ships Objective-C headers only, so this file declares the C++
// interfaces this target implements, with the same virtual function order and argument types as
// libwebrtc's api/crypto/frame_encryptor_interface.h, api/crypto/frame_decryptor_interface.h,
// api/ref_count.h and api/scoped_refptr.h. Checked against WebRTC-SDK 150.7871.08 (the exact pin of
// Package.swift and of the Android library) by disassembling the callers in that binary:
//
// - RefCountInterface: AddRef (vtable slot 0), Release (slot 1), virtual destructor (slots 2, 3);
// - FrameEncryptorInterface::Encrypt (slot 4): (media type as int, ssrc, additional data span,
//   frame span, encrypted frame span, size_t* bytes written) -> int, 0 on success;
//   GetMaxCiphertextByteSize (slot 5): (media type, frame size) -> size_t;
// - FrameDecryptorInterface::Decrypt (slot 4): (media type, const std::vector<uint32_t>& csrcs,
//   additional data span, encrypted frame span, frame span) -> Result{status, bytes_written}
//   returned in two registers; GetMaxPlaintextByteSize (slot 5);
// - On Android, org.webrtc.RtpSender.setFrameEncryptor / RtpReceiver.setFrameDecryptor pass the
//   pointer returned by FrameEncryptor.getNativeFrameEncryptor() (getNativeFrameDecryptor()) to
//   libwebrtc, which wraps it in a scoped_refptr (AddRef). The same interfaces and layout apply
//   (Itanium C++ ABI on arm64-v8a, armeabi-v7a, x86 and x86_64). This copy is identical to
//   sdks/swift/Sources/BeamWebRTCCrypto/webrtc_abi.h apart from this paragraph.
//
// Vtable encoding on Android: WebRTC-SDK's arm64-v8a binary is built by Chromium with *relative*
// vtables (each slot a 4-byte offset from the vtable start; the caller of AddRef runs
// `ldr x8, [obj]; ldrsw x9, [x8]; add x8, x8, x9; blr x8`, of Encrypt `ldrsw x9, [x8, #0x10]`), seen
// in Java_org_webrtc_RtpSender_nativeSetFrameEncryptor of the pinned AAR. armeabi-v7a, x86 and x86_64
// (and the iOS/macOS frameworks) use absolute 8-byte (4-byte on 32-bit) pointers. The Android build
// therefore compiles this layout with -fexperimental-relative-c++-abi-vtables on arm64-v8a only
// (src/main/cpp/CMakeLists.txt); beam_frame_crypto.cpp fails to compile if the flag and the ABI
// disagree, and JNI_OnLoad checks that its own vtables resolve inside the library.
//
// Spans are libwebrtc ArrayView / std::span: {pointer, size}. Re-check this file when the pin moves.

#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace beam_abi {

enum class MediaType : int { kAudio = 0, kVideo = 1, kData = 2, kUnsupported = 3 };

enum class RefCountReleaseStatus : int { kDroppedLastRef = 0, kOtherRefsRemained = 1 };

template <typename T>
struct Span {
  T* data;
  size_t size;
};

class RefCountInterface {
 public:
  virtual void AddRef() const = 0;
  virtual RefCountReleaseStatus Release() const = 0;

 protected:
  virtual ~RefCountInterface() = default;
};

class FrameEncryptorInterface : public RefCountInterface {
 public:
  ~FrameEncryptorInterface() override {}
  virtual int Encrypt(MediaType media_type,
                      uint32_t ssrc,
                      Span<const uint8_t> additional_data,
                      Span<const uint8_t> frame,
                      Span<uint8_t> encrypted_frame,
                      size_t* bytes_written) = 0;
  virtual size_t GetMaxCiphertextByteSize(MediaType media_type, size_t frame_size) = 0;
};

class FrameDecryptorInterface : public RefCountInterface {
 public:
  struct Result {
    enum class Status : int { kOk = 0, kRecoverable = 1, kFailedToDecrypt = 2, kUnknown = 3 };
    Result(Status status, size_t bytes_written) : status(status), bytes_written(bytes_written) {}
    Status status;
    size_t bytes_written;
  };

  ~FrameDecryptorInterface() override {}
  // The csrcs argument is a reference to libwebrtc's std::vector; it is never read here.
  virtual Result Decrypt(MediaType media_type,
                         const void* csrcs,
                         Span<const uint8_t> additional_data,
                         Span<const uint8_t> encrypted_frame,
                         Span<uint8_t> frame) = 0;
  virtual size_t GetMaxPlaintextByteSize(MediaType media_type, size_t encrypted_frame_size) = 0;
};

// webrtc::scoped_refptr: one pointer, non-trivial copy and destructor (so it is passed
// indirectly, like the original).
template <class T>
class scoped_refptr {
 public:
  scoped_refptr() : ptr_(nullptr) {}
  explicit scoped_refptr(T* p) : ptr_(p) {
    if (ptr_) ptr_->AddRef();
  }
  scoped_refptr(const scoped_refptr& other) : ptr_(other.ptr_) {
    if (ptr_) ptr_->AddRef();
  }
  ~scoped_refptr() {
    if (ptr_) ptr_->Release();
  }
  scoped_refptr& operator=(const scoped_refptr&) = delete;
  T* get() const { return ptr_; }

 private:
  T* ptr_;
};

// Reference counting shared by the two implementations.
template <class Interface>
class RefCounted : public Interface {
 public:
  void AddRef() const override { count_.fetch_add(1, std::memory_order_relaxed); }
  RefCountReleaseStatus Release() const override {
    if (count_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
      delete this;
      return RefCountReleaseStatus::kDroppedLastRef;
    }
    return RefCountReleaseStatus::kOtherRefsRemained;
  }

 protected:
  ~RefCounted() override = default;

 private:
  mutable std::atomic<int> count_{0};
};

}  // namespace beam_abi
