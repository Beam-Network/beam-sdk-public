// libwebrtc FrameEncryptorInterface / FrameDecryptorInterface for beam-sframe-v1 on Android
// (docs/media-delivery.md section 7.4). Each frame is handed to a Kotlin FrameTransformer through
// JNI; org.webrtc.RtpSender.setFrameEncryptor attaches the native object returned here.

#include <dlfcn.h>
#include <jni.h>
#include <pthread.h>

#include <atomic>
#include <mutex>

#include "webrtc_abi.h"

// The vtable encoding must match libjingle_peerconnection_so of the pinned WebRTC-SDK (webrtc_abi.h).
#if defined(__aarch64__)
#if !__has_feature(cxx_abi_relative_vtable)
#error "arm64-v8a: WebRTC-SDK uses relative vtables; build with -fexperimental-relative-c++-abi-vtables"
#endif
#elif __has_feature(cxx_abi_relative_vtable)
#error "only arm64-v8a uses relative vtables in WebRTC-SDK; remove -fexperimental-relative-c++-abi-vtables"
#endif

namespace {

JavaVM* g_vm = nullptr;
jmethodID g_transform = nullptr;
// False when the vtable self-check failed: no encryptor or decryptor is handed to libwebrtc.
bool g_abi_ok = false;
pthread_key_t g_detach_key;

// SFrame header (at most 17 bytes) and AES-GCM tag (16 bytes).
constexpr size_t kMaxOverhead = 33;

void DetachThread(void*) {
  if (g_vm) g_vm->DetachCurrentThread();
}

// libwebrtc's encoder and network threads are native: attach once, detach when the thread ends.
JNIEnv* Env() {
  JNIEnv* env = nullptr;
  if (g_vm->GetEnv(reinterpret_cast<void**>(&env), JNI_VERSION_1_6) == JNI_OK) return env;
  if (g_vm->AttachCurrentThreadAsDaemon(&env, nullptr) != JNI_OK) return nullptr;
  pthread_setspecific(g_detach_key, env);
  return env;
}

// Holds the Kotlin transformer; detach() makes later frames fail (dropped or refused).
class TransformerSlot {
 public:
  TransformerSlot(JNIEnv* env, jobject transformer) : transformer_(transformer ? env->NewGlobalRef(transformer) : nullptr) {}
  ~TransformerSlot() { Clear(); }

  void Clear() {
    std::lock_guard<std::mutex> guard(mutex_);
    if (!transformer_) return;
    if (JNIEnv* env = Env()) env->DeleteGlobalRef(transformer_);
    transformer_ = nullptr;
  }

  // Returns bytes written, -1 to fail, -2 for recoverable (no key yet).
  long Transform(beam_abi::MediaType type, const uint8_t* input, size_t length, uint8_t* output, size_t capacity) {
    JNIEnv* env = Env();
    if (!env) return -1;
    jobject transformer;
    {
      std::lock_guard<std::mutex> guard(mutex_);
      if (!transformer_) return -1;
      transformer = env->NewLocalRef(transformer_);
    }
    jbyteArray in = env->NewByteArray(static_cast<jsize>(length));
    if (!in) {
      env->DeleteLocalRef(transformer);
      return -1;
    }
    env->SetByteArrayRegion(in, 0, static_cast<jsize>(length), reinterpret_cast<const jbyte*>(input));
    jint kind = type == beam_abi::MediaType::kVideo ? 1 : 0;
    auto out = static_cast<jbyteArray>(env->CallObjectMethod(transformer, g_transform, kind, in));
    long written = -1;
    if (env->ExceptionCheck()) {
      env->ExceptionClear();
    } else if (out) {
      jsize size = env->GetArrayLength(out);
      if (size == 0) {
        written = -2;  // the transformer's RECOVERABLE marker
      } else if (static_cast<size_t>(size) <= capacity) {
        env->GetByteArrayRegion(out, 0, size, reinterpret_cast<jbyte*>(output));
        written = size;
      }
      env->DeleteLocalRef(out);
    }
    env->DeleteLocalRef(in);
    env->DeleteLocalRef(transformer);
    return written;
  }

 private:
  std::mutex mutex_;
  jobject transformer_;
};

class Encryptor final : public beam_abi::RefCounted<beam_abi::FrameEncryptorInterface> {
 public:
  Encryptor(JNIEnv* env, jobject transformer) : slot_(env, transformer) {}
  void Detach() { slot_.Clear(); }

  int Encrypt(beam_abi::MediaType media_type, uint32_t, beam_abi::Span<const uint8_t>, beam_abi::Span<const uint8_t> frame,
              beam_abi::Span<uint8_t> encrypted_frame, size_t* bytes_written) override {
    long written = slot_.Transform(media_type, frame.data, frame.size, encrypted_frame.data, encrypted_frame.size);
    if (written < 0) {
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
  Decryptor(JNIEnv* env, jobject transformer) : slot_(env, transformer) {}
  void Detach() { slot_.Clear(); }

  Result Decrypt(beam_abi::MediaType media_type, const void*, beam_abi::Span<const uint8_t>, beam_abi::Span<const uint8_t> encrypted_frame,
                 beam_abi::Span<uint8_t> frame) override {
    long written = slot_.Transform(media_type, encrypted_frame.data, encrypted_frame.size, frame.data, frame.size);
    if (written == -2) return Result(Result::Status::kRecoverable, 0);
    if (written < 0) return Result(Result::Status::kFailedToDecrypt, 0);
    return Result(Result::Status::kOk, static_cast<size_t>(written));
  }

  size_t GetMaxPlaintextByteSize(beam_abi::MediaType, size_t encrypted_frame_size) override { return encrypted_frame_size; }

 private:
  ~Decryptor() override = default;
  TransformerSlot slot_;
};

}  // namespace

// Resolves slot 0 (AddRef) of an object's vtable the way libwebrtc's callers do on this ABI and checks
// that it lands in this library: catches a build whose vtable encoding differs from the expected one.
bool VtableSelfCheck(const void* object) {
  const char* vtable = *reinterpret_cast<const char* const*>(object);
#if defined(__aarch64__)
  const void* target = vtable + *reinterpret_cast<const int32_t*>(vtable);
#else
  const void* target = *reinterpret_cast<const void* const*>(vtable);
#endif
  Dl_info self{};
  Dl_info slot{};
  if (!dladdr(reinterpret_cast<const void*>(&VtableSelfCheck), &self) || !dladdr(target, &slot)) return false;
  return self.dli_fbase == slot.dli_fbase;
}

extern "C" JNIEXPORT jint JNI_OnLoad(JavaVM* vm, void*) {
  g_vm = vm;
  pthread_key_create(&g_detach_key, DetachThread);
  JNIEnv* env = nullptr;
  if (vm->GetEnv(reinterpret_cast<void**>(&env), JNI_VERSION_1_6) != JNI_OK) return JNI_ERR;
  jclass transformer = env->FindClass("network/beam/media/FrameTransformer");
  if (!transformer) return JNI_ERR;
  g_transform = env->GetMethodID(transformer, "transform", "(I[B)[B");
  env->DeleteLocalRef(transformer);
  if (!g_transform) return JNI_ERR;
  // A throwaway object (no transformer, never handed to libwebrtc) for the self-check.
  auto* probe = new Encryptor(env, nullptr);
  probe->AddRef();
  g_abi_ok = VtableSelfCheck(static_cast<beam_abi::FrameEncryptorInterface*>(probe));
  probe->Release();
  return JNI_VERSION_1_6;
}

extern "C" JNIEXPORT jboolean JNICALL Java_network_beam_media_NativeFrameCrypto_nativeAbiOk(JNIEnv*, jclass) {
  return g_abi_ok ? JNI_TRUE : JNI_FALSE;
}

// The returned pointer carries one reference owned by Kotlin (released by nativeRelease).
extern "C" JNIEXPORT jlong JNICALL Java_network_beam_media_NativeFrameCrypto_nativeCreateEncryptor(JNIEnv* env, jclass, jobject transformer) {
  if (!g_abi_ok) return 0;
  auto* encryptor = new Encryptor(env, transformer);
  encryptor->AddRef();
  return reinterpret_cast<jlong>(static_cast<beam_abi::FrameEncryptorInterface*>(encryptor));
}

extern "C" JNIEXPORT jlong JNICALL Java_network_beam_media_NativeFrameCrypto_nativeCreateDecryptor(JNIEnv* env, jclass, jobject transformer) {
  if (!g_abi_ok) return 0;
  auto* decryptor = new Decryptor(env, transformer);
  decryptor->AddRef();
  return reinterpret_cast<jlong>(static_cast<beam_abi::FrameDecryptorInterface*>(decryptor));
}

extern "C" JNIEXPORT void JNICALL Java_network_beam_media_NativeFrameCrypto_nativeDetach(JNIEnv*, jclass, jlong pointer, jboolean encryptor) {
  if (!pointer) return;
  if (encryptor) {
    static_cast<Encryptor*>(reinterpret_cast<beam_abi::FrameEncryptorInterface*>(pointer))->Detach();
  } else {
    static_cast<Decryptor*>(reinterpret_cast<beam_abi::FrameDecryptorInterface*>(pointer))->Detach();
  }
}

extern "C" JNIEXPORT void JNICALL Java_network_beam_media_NativeFrameCrypto_nativeRelease(JNIEnv*, jclass, jlong pointer, jboolean encryptor) {
  if (!pointer) return;
  if (encryptor) {
    reinterpret_cast<beam_abi::FrameEncryptorInterface*>(pointer)->Release();
  } else {
    reinterpret_cast<beam_abi::FrameDecryptorInterface*>(pointer)->Release();
  }
}
