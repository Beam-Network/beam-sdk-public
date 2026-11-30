cmake_minimum_required(VERSION 3.22.1)
project(beam_frame_crypto CXX)

# libwebrtc frame encryptor/decryptor implemented here and forwarding frames to Kotlin through JNI.
# No link against libjingle_peerconnection_so: libwebrtc only calls through the vtable.
add_library(beam_frame_crypto SHARED beam_frame_crypto.cpp)
target_compile_features(beam_frame_crypto PRIVATE cxx_std_17)
target_link_libraries(beam_frame_crypto PRIVATE log)

# WebRTC-SDK's arm64-v8a libjingle_peerconnection_so is built by Chromium with relative vtables
# (4-byte self-relative slots; its calls read `ldrsw x9, [vtable, #slot*4]; add x8, x8, x9`).
# Our vtables must use the same layout on that ABI only; armeabi-v7a, x86 and x86_64 use absolute
# pointers (see webrtc_abi.h). The source refuses to compile with the wrong choice.
if(ANDROID_ABI STREQUAL "arm64-v8a")
  target_compile_options(beam_frame_crypto PRIVATE -fexperimental-relative-c++-abi-vtables)
endif()

# Only the JNI entry points are exported (JNIEXPORT); the static libc++ stays internal.
set_target_properties(beam_frame_crypto PROPERTIES CXX_VISIBILITY_PRESET hidden VISIBILITY_INLINES_HIDDEN ON)

# 16 KB page size (Android 15+ devices and Play requirement); static library symbols not exported.
target_link_options(beam_frame_crypto PRIVATE "-Wl,-z,max-page-size=16384" "-Wl,--exclude-libs,ALL")
