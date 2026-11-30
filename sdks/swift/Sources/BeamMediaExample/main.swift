// Joins a Beam media session from the command line (macOS build of the iOS SDK), publishes the
// microphone when the token allows it, and prints every event:
//
//   BEAM_MEDIA_DIRECTORY_URL=https://<directory host> \
//   BEAM_MEDIA_TOKEN=bmt1.… \
//   BEAM_MEDIA_KEYS_URL=https://<customer backend>/media-keys \   (e2ee sessions)
//   swift run BeamMediaExample
import BeamMedia
import BeamMediaCore
import Foundation

@MainActor
func run() async {
    let env = ProcessInfo.processInfo.environment
    guard let directory = env["BEAM_MEDIA_DIRECTORY_URL"].flatMap(URL.init(string:)), let token = env["BEAM_MEDIA_TOKEN"] else {
        print("set BEAM_MEDIA_DIRECTORY_URL and BEAM_MEDIA_TOKEN")
        exit(2)
    }
    var options = MediaOptions(directoryURL: directory)
    if let keys = env["BEAM_MEDIA_KEYS_URL"].flatMap(URL.init(string:)) {
        options.e2ee = E2EEOptions(keyProvider: customerKeyProvider(url: keys))
    }
    do {
        switch try await BeamMedia.connect(.token(token), options: options) {
        case let .call(session as RealtimeSession), let .stage(session as RealtimeSession):
            print("joined \(session.sessionId) protection=\(session.protection.mode) node participants=\(session.participants.count)")
            let events = session.events()
            if session.canPublish { _ = try await session.publishMicrophone() }
            for await event in events {
                print(event)
                if case .closed = event { break }
            }
        case let .player(player):
            print("playing \(player.sessionId)")
            player.play()
            for await event in player.events() {
                print(event)
                if case .closed = event { break }
            }
        }
    } catch {
        print("failed: \(error)")
        exit(1)
    }
}

Task { @MainActor in
    await run()
    exit(0)
}
RunLoop.main.run()
