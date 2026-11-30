package network.beam.media.example

import android.Manifest
import android.app.Activity
import android.content.pm.PackageManager
import android.os.Bundle
import android.util.Log
import android.widget.FrameLayout
import kotlinx.coroutines.MainScope
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import network.beam.media.Call
import network.beam.media.E2eeOptions
import network.beam.media.MediaOptions
import network.beam.media.MediaSessionEvent
import network.beam.media.PeerFactory
import network.beam.media.contracts.TokenSource
import network.beam.media.contracts.customerKeyProvider
import org.webrtc.SurfaceViewRenderer

/** Joins the call named by the token, publishes camera and microphone, shows the first remote video. */
class MainActivity : Activity() {
    private val scope = MainScope()
    private var call: Call? = null
    private lateinit var renderer: SurfaceViewRenderer

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        renderer = SurfaceViewRenderer(this).apply { init(PeerFactory.eglBase.eglBaseContext, null) }
        setContentView(FrameLayout(this).apply { addView(renderer) })
        val permissions = arrayOf(Manifest.permission.CAMERA, Manifest.permission.RECORD_AUDIO)
        if (permissions.any { checkSelfPermission(it) != PackageManager.PERMISSION_GRANTED }) requestPermissions(permissions, 1) else join()
    }

    override fun onRequestPermissionsResult(requestCode: Int, permissions: Array<out String>, grantResults: IntArray) {
        super.onRequestPermissionsResult(requestCode, permissions, grantResults)
        join()
    }

    private fun join() {
        val directory = intent.getStringExtra("directory") ?: return fail("missing --es directory")
        val token = intent.getStringExtra("token") ?: return fail("missing --es token")
        val keys = intent.getStringExtra("keys")
        val options = MediaOptions(this, directory, e2ee = keys?.let { E2eeOptions(customerKeyProvider(it)) })
        scope.launch {
            try {
                val joined = Call.join(TokenSource.of(token), options)
                call = joined
                launch {
                    joined.events.collect { event ->
                        Log.i(TAG, event.toString())
                        if (event is MediaSessionEvent.TrackSubscribed && event.track.videoTrack != null) event.track.attach(renderer)
                    }
                }
                Log.i(TAG, "joined ${joined.sessionId} protection=${joined.protection.mode}")
                if (joined.canPublish) {
                    joined.publishMicrophone()
                    joined.publishCamera()
                }
            } catch (error: Exception) {
                fail("join failed: $error")
            }
        }
    }

    private fun fail(message: String) {
        Log.e(TAG, message)
    }

    override fun onDestroy() {
        val current = call
        scope.launch { current?.leave() }.invokeOnCompletion { scope.cancel() }
        renderer.release()
        super.onDestroy()
    }

    private companion object {
        const val TAG = "BeamMediaExample"
    }
}
