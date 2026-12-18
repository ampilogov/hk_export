//
//  fitness_exporterApp.swift
//  fitness_exporter
//
//  Created by Artem Zinchenko on 3/23/24.
//

import Combine
import SwiftUI
import UIKit

final class HRVSessionOwner: ObservableObject {
    let manager: BluetoothManager
    let continuousRecorder: ContinuousRecorder
    let eventBridge: HRVEventBridge
    @Published private(set) var recordingActive = false

    init(manager: BluetoothManager = BluetoothManager()) {
        self.manager = manager
        continuousRecorder = ContinuousRecorder(manager: manager)
        eventBridge = HRVEventBridge(manager: manager)
        continuousRecorder.$captureStart
            .combineLatest(continuousRecorder.$waitingToResume)
            .map { start, waiting in start != nil || waiting }
            .removeDuplicates()
            .assign(to: &$recordingActive)
        continuousRecorder.recoverPendingFiles()
        continuousRecorder.resumeIfRequested()
    }
}

@main
struct fitness_exporterApp: App {
    @UIApplicationDelegateAdaptor(AppDelegate.self) var appDelegate

    var body: some Scene {
        WindowGroup {
            NavigationView {
                ContentView()
            }
        }
    }
}

struct ContentView: View {
    @State private var isProcessing: Bool = false
    @StateObject private var hrvSession = HRVSessionOwner()

    private enum Tab: Hashable {
        case treadmill, hrv, upload, export, settings
    }
    @State private var selection: Tab = .treadmill

    var body: some View {
        TabView(selection: $selection) {
            TreadmillView(manager: hrvSession.manager)
                .tabItem { Label("Treadmill", systemImage: "figure.walk") }
                .tag(Tab.treadmill)

            HRVView(session: hrvSession, isProcessing: isProcessing)
                .tabItem {
                    Label("HRV", systemImage: "waveform.path.ecg")
                }
                .tag(Tab.hrv)

            UploadView()
                .tabItem {
                    Label("Upload", systemImage: "tray.and.arrow.up")
                }
                .tag(Tab.upload)

            DateRangeExporterView(isProcessing: $isProcessing)
                .tabItem {
                    Label("Export", systemImage: "house")
                }
                .tag(Tab.export)

            SettingsView(
                isRecordingActive: hrvSession.recordingActive,
                isAppProcessing: isProcessing
            )
                .tabItem {
                    Label("Settings", systemImage: "gear")
                }
                .tag(Tab.settings)
        }
    }
}
