# JNI callbacks of libbeam_frame_crypto.
-keep class network.beam.media.FrameTransformer { *; }
-keep class * implements network.beam.media.FrameTransformer { *; }
-keep class org.webrtc.** { *; }
