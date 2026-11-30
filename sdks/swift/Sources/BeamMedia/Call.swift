import BeamMediaCore
import Foundation
import WebRTC

/// A call (`interactive` profile: calls, DMs, screen share, voice agents). Everyone may publish
/// with a publish token; e2ee by default with the customer key provider (section 9.3).
@MainActor
public final class Call: RealtimeSession {
    /// Joins a call session with a media token (`beam-media-token/v1`) or a token function.
    public static func join(_ token: TokenSource, options: MediaOptions) async throws -> Call {
        let value = try await token.resolve(.initial)
        let receiptKey = ReceiptKey()
        let response = try await options.directory(receiptKey).join(token: value, transport: .rtc, rttHints: options.rttHints)
        guard response.deliveryProfile == .interactive else {
            throw BeamMediaError.invalidResponse("session \(response.sessionId) is \(response.deliveryProfile.rawValue), not a call")
        }
        let call = try Call(tokenSource: token, token: value, options: options, join: response, receiptKey: receiptKey)
        try await call.start()
        return call
    }
}

/// A stage (`stage` profile): few speakers, many listeners through relays. Listeners hold a
/// subscribe token and are counted, not announced (`listenerCount`).
@MainActor
public final class Stage: RealtimeSession {
    public static func join(_ token: TokenSource, options: MediaOptions) async throws -> Stage {
        let value = try await token.resolve(.initial)
        let receiptKey = ReceiptKey()
        let response = try await options.directory(receiptKey).join(token: value, transport: .rtc, rttHints: options.rttHints)
        guard response.deliveryProfile == .stage else {
            throw BeamMediaError.invalidResponse("session \(response.sessionId) is \(response.deliveryProfile.rawValue), not a stage")
        }
        let stage = try Stage(tokenSource: token, token: value, options: options, join: response, receiptKey: receiptKey)
        try await stage.start()
        return stage
    }

    /// Listener promotion: the app backend signs a `publish` token for the SAME identity. The WHEP
    /// connection and the participant stay; the directory gives the origin's WHIP endpoint.
    public func promote(_ token: String) async throws {
        try await adoptToken(token)
    }
}

/// What `BeamMedia.connect` returns, by the session's delivery profile.
public enum MediaConnection {
    case call(Call)
    case stage(Stage)
    case player(Player)
}

public enum BeamMedia {
    /// Joins whatever session the token names (`transport: "auto"`): a call, a stage, or HLS
    /// playback for broadcasts and recordings.
    @MainActor
    public static func connect(_ token: TokenSource, options: MediaOptions) async throws -> MediaConnection {
        let value = try await token.resolve(.initial)
        let receiptKey = ReceiptKey()
        let response = try await options.directory(receiptKey).join(token: value, transport: .auto, rttHints: options.rttHints)
        switch response.deliveryProfile {
        case .interactive where response.rtc != nil:
            let call = try Call(tokenSource: token, token: value, options: options, join: response, receiptKey: receiptKey)
            try await call.start()
            return .call(call)
        case .stage where response.rtc != nil:
            let stage = try Stage(tokenSource: token, token: value, options: options, join: response, receiptKey: receiptKey)
            try await stage.start()
            return .stage(stage)
        default:
            return .player(try await Player.load(tokenSource: token, token: value, options: options, join: response, receiptKey: receiptKey))
        }
    }
}
