// Beam media SDK for Android: calls, stages and LL-HLS
// playback on Beam's media network. libwebrtc comes from the WebRTC-SDK Android distribution
// (BSD-3-Clause), declared below and resolved by Gradle, never vendored.
plugins {
    id("com.android.library") version "8.13.2"
    id("org.jetbrains.kotlin.android") version "2.2.21"
}

android {
    namespace = "network.beam.media"
    compileSdk = 36
    // Pinned: libbeam_frame_crypto is built with this NDK (16 KB pages, relative vtables on arm64).
    ndkVersion = "27.2.12479018"

    defaultConfig {
        minSdk = 24
        consumerProguardFiles("consumer-rules.pro")
        externalNativeBuild {
            cmake { cppFlags += listOf("-std=c++17", "-fno-exceptions", "-fno-rtti") }
        }
    }

    // libbeam_frame_crypto: libwebrtc's FrameEncryptorInterface / FrameDecryptorInterface
    // implemented in C++ and forwarding every frame to Kotlin (src/main/cpp).
    externalNativeBuild {
        cmake { path = file("src/main/cpp/CMakeLists.txt") }
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }

    testOptions {
        unitTests.isReturnDefaultValues = true
    }

    publishing {
        singleVariant("release") { withSourcesJar() }
    }
}

kotlin {
    jvmToolchain(17)
}

dependencies {
    // Pinned exactly: src/main/cpp/webrtc_abi.h matches this release's frame crypto interfaces.
    api("io.github.webrtc-sdk:android:150.7871.08")
    api("androidx.media3:media3-exoplayer:1.11.1")
    api("androidx.media3:media3-exoplayer-hls:1.11.1")
    // Public API types: MediaHttp wraps an OkHttpClient; events are coroutines Flows.
    api("com.squareup.okhttp3:okhttp:4.12.0")
    implementation("androidx.annotation:annotation-experimental:1.4.1")
    api("org.jetbrains.kotlinx:kotlinx-coroutines-android:1.10.2")
    // Ed25519 (token and segment manifest verification) on every API level.
    implementation("org.bouncycastle:bcprov-jdk18on:1.82")

    testImplementation("junit:junit:4.13.2")
}
