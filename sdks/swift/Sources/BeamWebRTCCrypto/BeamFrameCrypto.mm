#import "BeamWebRTCCrypto.h"

#import <WebRTC/WebRTC.h>
#import <os/lock.h>

#include "webrtc_abi.h"

// The hooks implemented by RTCRtpSender.mm / RTCRtpReceiver.mm (private "+Native" headers there).
@interface RTCRtpSender (BeamFrameCrypto)
- (void)setFrameEncryptor:(beam_abi::scoped_refptr<beam_abi::FrameEncryptorInterface>)frameEncryptor;
@end

@interface RTCRtpReceiver (BeamFrameCrypto)
- (void)setFrameDecryptor:(beam_abi::scoped_refptr<beam_abi::FrameDecryptorInterface>)frameDecryptor;
@end

namespace {

// SFrame header (at most 17 bytes) and AES-GCM tag (16 bytes).
constexpr size_t kMaxOverhead = 33;

BeamFrameMediaKind Kind(beam_abi::MediaType type) {
  return type == beam_abi::MediaType::kVideo ? BeamFrameMediaKindVideo : BeamFrameMediaKindAudio;
}

// Holds the transformer under a lock so detach can race with frames on libwebrtc threads.
class TransformerSlot {
 public:
  explicit TransformerSlot(id<BeamFrameTransformer> transformer)
      : transformer_((void*)CFBridgingRetain(transformer)) {}
  ~TransformerSlot() { Clear(); }

  void Clear() {
    os_unfair_lock_lock(&lock_);
    void* old = transformer_;
    transformer_ = nullptr;
    os_unfair_lock_unlock(&lock_);
    if (old) CFRelease(old);
  }

  NSInteger Transform(const uint8_t* input, size_t length, beam_abi::MediaType type, uint8_t* output, size_t capacity) {
    os_unfair_lock_lock(&lock_);
    void* raw = transformer_;
    if (raw) CFRetain(raw);
    os_unfair_lock_unlock(&lock_);
    if (!raw) return -1;
    NSInteger written;
    @autoreleasepool {
      id<BeamFrameTransformer> transformer = (__bridge id<BeamFrameTransformer>)raw;
      written = [transformer transformFrame:input length:length kind:Kind(type) output:output capacity:capacity];
    }
    CFRelease(raw);
    return written;
  }

 private:
  os_unfair_lock lock_ = OS_UNFAIR_LOCK_INIT;
  void* transformer_;
};

class Encryptor final : public beam_abi::RefCounted<beam_abi::FrameEncryptorInterface> {
 public:
  explicit Encryptor(id<BeamFrameTransformer> transformer) : slot_(transformer) {}
  void Detach() { slot_.Clear(); }

  int Encrypt(beam_abi::MediaType media_type, uint32_t, beam_abi::Span<const uint8_t>, beam_abi::Span<const uint8_t> frame,
              beam_abi::Span<uint8_t> encrypted_frame, size_t* bytes_written) override {
    NSInteger written = slot_.Transform(frame.data, frame.size, media_type, encrypted_frame.data, encrypted_frame.size);
    if (written < 0 || static_cast<size_t>(written) > encrypted_frame.size) {
      *bytes_written = 0;
      return 1;  // libwebrtc drops the frame
    }
    *bytes_written = static_cast<size_t>(written);
    return 0;
  }

  size_t GetMaxCiphertextByteSize(beam_abi::MediaType, size_t frame_size) override { return frame_size + kMaxOverhead; }

 private:
  ~Encryptor() override = default;
  TransformerSlot slot_;
};

class Decryptor final : public beam_abi::RefCounted<beam_abi::FrameDecryptorInterface> {
 public:
  explicit Decryptor(id<BeamFrameTransformer> transformer) : slot_(transformer) {}
  void Detach() { slot_.Clear(); }

  Result Decrypt(beam_abi::MediaType media_type, const void*, beam_abi::Span<const uint8_t>, beam_abi::Span<const uint8_t> encrypted_frame,
                 beam_abi::Span<uint8_t> frame) override {
    NSInteger written = slot_.Transform(encrypted_frame.data, encrypted_frame.size, media_type, frame.data, frame.size);
    if (written == -2) return Result(Result::Status::kRecoverable, 0);
    if (written < 0 || static_cast<size_t>(written) > frame.size) return Result(Result::Status::kFailedToDecrypt, 0);
    return Result(Result::Status::kOk, static_cast<size_t>(written));
  }

  size_t GetMaxPlaintextByteSize(beam_abi::MediaType, size_t encrypted_frame_size) override { return encrypted_frame_size; }

 private:
  ~Decryptor() override = default;
  TransformerSlot slot_;
};

}  // namespace

@implementation BeamFrameCryptor {
  Encryptor* _encryptor;
  Decryptor* _decryptor;
}

+ (NSUInteger)maxOverhead {
  return kMaxOverhead;
}

+ (nullable instancetype)attachEncryptorToSender:(id)sender transformer:(id<BeamFrameTransformer>)transformer {
  if (![sender isKindOfClass:[RTCRtpSender class]] || ![sender respondsToSelector:@selector(setFrameEncryptor:)]) return nil;
  BeamFrameCryptor* cryptor = [[BeamFrameCryptor alloc] init];
  cryptor->_encryptor = new Encryptor(transformer);
  cryptor->_encryptor->AddRef();  // our reference, released in dealloc
  [(RTCRtpSender*)sender setFrameEncryptor:beam_abi::scoped_refptr<beam_abi::FrameEncryptorInterface>(cryptor->_encryptor)];
  return cryptor;
}

+ (nullable instancetype)attachDecryptorToReceiver:(id)receiver transformer:(id<BeamFrameTransformer>)transformer {
  if (![receiver isKindOfClass:[RTCRtpReceiver class]] || ![receiver respondsToSelector:@selector(setFrameDecryptor:)]) return nil;
  BeamFrameCryptor* cryptor = [[BeamFrameCryptor alloc] init];
  cryptor->_decryptor = new Decryptor(transformer);
  cryptor->_decryptor->AddRef();
  [(RTCRtpReceiver*)receiver setFrameDecryptor:beam_abi::scoped_refptr<beam_abi::FrameDecryptorInterface>(cryptor->_decryptor)];
  return cryptor;
}

- (void)detach {
  if (_encryptor) _encryptor->Detach();
  if (_decryptor) _decryptor->Detach();
}

- (void)dealloc {
  [self detach];
  if (_encryptor) _encryptor->Release();
  if (_decryptor) _decryptor->Release();
  _encryptor = nullptr;
  _decryptor = nullptr;
#if !__has_feature(objc_arc)
  [super dealloc];
#endif
}

@end
