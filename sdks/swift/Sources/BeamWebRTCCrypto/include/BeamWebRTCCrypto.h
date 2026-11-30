// Frame encryption hooks of libwebrtc for beam-sframe-v1 (docs/media-delivery.md section 7.4).
//
// libwebrtc encrypts each encoded frame through webrtc::FrameEncryptorInterface (RtpSender) and
// decrypts through webrtc::FrameDecryptorInterface (RtpReceiver). Its Objective-C SDK implements
// -[RTCRtpSender setFrameEncryptor:] and -[RTCRtpReceiver setFrameDecryptor:] but keeps them in
// private headers. This target implements both C++ interfaces and forwards every frame to an
// Objective-C transformer (implemented in Swift by BeamMedia), then attaches them through those
// methods.

#import <Foundation/Foundation.h>

NS_ASSUME_NONNULL_BEGIN

typedef NS_ENUM(NSInteger, BeamFrameMediaKind) {
  BeamFrameMediaKindAudio = 0,
  BeamFrameMediaKindVideo = 1,
};

typedef NS_ENUM(NSInteger, BeamFrameDecryptStatus) {
  BeamFrameDecryptStatusOk = 0,
  /// No key for the frame's KID yet: libwebrtc may stash it and retry (section 7.5).
  BeamFrameDecryptStatusRecoverable = 1,
  BeamFrameDecryptStatusFailed = 2,
};

/// Called on libwebrtc's encoder and network threads, synchronously, for every frame.
@protocol BeamFrameTransformer <NSObject>
/// Writes the transformed frame into output (capacity bytes). Returns the bytes written, or -1
/// to drop the frame. For decryption, -2 means recoverable (no key yet).
- (NSInteger)transformFrame:(const uint8_t *)input
                     length:(NSUInteger)length
                       kind:(BeamFrameMediaKind)kind
                     output:(uint8_t *)output
                   capacity:(NSUInteger)capacity;
@end

/// Owns one native frame encryptor or decryptor bound to a transformer.
@interface BeamFrameCryptor : NSObject
/// Extra bytes an encryptor may add (SFrame header and tag): libwebrtc sizes buffers with it.
@property(class, nonatomic, readonly) NSUInteger maxOverhead;

/// Attaches an encryptor to an RTCRtpSender (pass the sender object). Returns nil when the
/// libwebrtc build lacks the hook.
+ (nullable instancetype)attachEncryptorToSender:(id)sender
                                    transformer:(id<BeamFrameTransformer>)transformer
    NS_SWIFT_NAME(attachEncryptor(toSender:transformer:));
/// Attaches a decryptor to an RTCRtpReceiver.
+ (nullable instancetype)attachDecryptorToReceiver:(id)receiver
                                     transformer:(id<BeamFrameTransformer>)transformer
    NS_SWIFT_NAME(attachDecryptor(toReceiver:transformer:));

/// Stops forwarding: frames pass to the transformer no more and are dropped (encrypt) or refused
/// (decrypt) until the native object is released by libwebrtc.
- (void)detach;
@end

NS_ASSUME_NONNULL_END
