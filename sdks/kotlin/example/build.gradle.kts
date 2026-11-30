// Minimal sample: joins a Beam call with a media token and the customer key provider, publishes
// camera and microphone, renders the first remote video. Values come from the launch intent:
//   adb shell am start -n network.beam.media.example/.MainActivity \
//     --es directory https://<directory host> --es token bmt1.… --es keys https://<backend>/media-keys
plugins {
    id("com.android.application")
    id("org.jetbrains.kotlin.android")
}

android {
    namespace = "network.beam.media.example"
    compileSdk = 36

    defaultConfig {
        applicationId = "network.beam.media.example"
        minSdk = 24
        targetSdk = 36
        versionCode = 1
        versionName = "0.1.0"
    }

    // The sample has no unit tests; the SDK's vector filter must not fail it.
    testOptions {
        unitTests.all { it.filter.isFailOnNoMatchingTests = false }
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }
}

kotlin {
    jvmToolchain(17)
}

dependencies {
    implementation(project(":"))
}
