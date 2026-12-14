//
//  fitness_exporterApp.swift
//  fitness_exporter
//
//  Created by Artem Zinchenko on 3/23/24.
//

import SwiftUI
import UIKit

struct AppRecordingStatus: Equatable {
    let startedAt: Date
    let modeName: String
}

final class HRVSessionOwner: ObservableObject {
    let manager: BluetoothManager
    let continuousRecorder: ContinuousRecorder
    let eventBridge: HRVEventBridge

    init() {
        let manager = BluetoothManager()
        self.manager = manager
        continuousRecorder = ContinuousRecorder(manager: manager)
        eventBridge = HRVEventBridge(manager: manager)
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
    @State private var activeRecording: AppRecordingStatus?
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

            HRVView(
                isProcessing: $isProcessing,
                activeRecording: $activeRecording,
                manager: hrvSession.manager,
                continuousRecorder: hrvSession.continuousRecorder,
                eventBridge: hrvSession.eventBridge
            )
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
                isRecordingActive: activeRecording != nil,
                isAppProcessing: isProcessing
            )
                .tabItem {
                    Label("Settings", systemImage: "gear")
                }
                .tag(Tab.settings)
        }
    }
}
