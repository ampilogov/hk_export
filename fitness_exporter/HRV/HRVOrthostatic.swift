import AVFoundation
import Combine
import CoreLocation
import UIKit
import UserNotifications

/// A nil stage is the undo countdown. No markers or prompts are produced until it expires.
struct OrthostaticProtocol {
    static let countdown: TimeInterval = 10
    static let standingConfirmationTimeout: TimeInterval = 5 * 60

    let warmup: TimeInterval
    let laying: TimeInterval
    let standing: TimeInterval
    private(set) var stage: HRVStage?
    private(set) var deadline: Date?

    init(warmup: TimeInterval, laying: TimeInterval, standing: TimeInterval, now: Date = Date()) {
        self.warmup = warmup
        self.laying = laying
        self.standing = standing
        deadline = now.addingTimeInterval(Self.countdown)
    }

    mutating func advance(at now: Date, confirmStanding: Bool = false) -> HRVStage? {
        if confirmStanding {
            guard stage == .waitingForStanding else { return nil }
        } else {
            guard let deadline, now >= deadline else { return nil }
        }

        switch stage {
        case nil:
            stage = .preLaying
            deadline = now.addingTimeInterval(warmup)
        case .preLaying:
            stage = .laying
            deadline = now.addingTimeInterval(laying)
        case .laying:
            stage = .waitingForStanding
            deadline = now.addingTimeInterval(standing == 0 ? 0 : Self.standingConfirmationTimeout)
        case .waitingForStanding:
            // A tap after the deadline must also time out if iOS delayed the timer.
            if standing > 0, let deadline, now >= deadline { return cancel() }
            stage = .standing
            deadline = now.addingTimeInterval(standing)
        case .standing:
            stage = .cooldown
            deadline = now.addingTimeInterval(2)
        case .cooldown:
            stage = .done
            deadline = nil
        case .done, .cancelled:
            return nil
        }
        return stage
    }

    mutating func cancel() -> HRVStage? {
        guard stage != .done, stage != .cancelled else { return nil }
        let started = stage != nil
        deadline = nil
        stage = .cancelled
        return started ? .cancelled : nil
    }
}

/// Main-run-loop guidance for one annotation. The continuous recorder owns
/// capture, storage, uploads and HealthKit throughout the protocol.
final class OrthostaticHRV: NSObject, ObservableObject, CLLocationManagerDelegate, AVSpeechSynthesizerDelegate {
    typealias MarkStage = (HRVStage, Date, LocationSample?) -> [HRVStage: StageMetrics]?

    @Published private(set) var test: OrthostaticProtocol?
    @Published private(set) var metrics: [HRVStage: StageMetrics]?
    @Published private(set) var notice: String?

    private var markStage: MarkStage?
    private var timer: Timer?
    private var standReminder: Timer?
    private lazy var speech = AVSpeechSynthesizer()
    private let notificationID = "OrthostaticStandNotification0"
    private var locationManager: CLLocationManager?
    private var location: LocationSample?

    func start(_ newTest: OrthostaticProtocol, markStage: @escaping MarkStage) {
        guard test == nil else { return }
        notice = nil
        self.markStage = markStage
        test = newTest
        scheduleNextStage()
    }

    func startStanding() {
        guard test?.stage == .waitingForStanding else { return }
        advance(confirmStanding: true)
    }

    func cancel(interrupted: Bool = false) {
        guard var current = test else { return }
        if let stage = current.cancel() {
            _ = markStage?(stage, Date(), nil)
        }
        notice = interrupted ? "Orthostatic test interrupted." : "Orthostatic test cancelled."
        finish()
    }

    private func scheduleNextStage() {
        timer?.invalidate()
        guard let deadline = test?.deadline else { return }
        let timer = Timer(fire: deadline, interval: 0, repeats: false) { [weak self] _ in
            self?.advance()
        }
        self.timer = timer
        RunLoop.main.add(timer, forMode: .common)
    }

    private func advance(confirmStanding: Bool = false) {
        let now = Date()
        guard var current = test else { return }
        guard let stage = current.advance(at: now, confirmStanding: confirmStanding) else {
            scheduleNextStage()
            return
        }
        test = current
        let result = markStage?(stage, now, stage == .done ? location : nil)
        switch stage {
        case .preLaying:
            metrics = nil
            let manager = CLLocationManager()
            locationManager = manager
            manager.delegate = self
            manager.requestWhenInUseAuthorization()
            manager.requestLocation()
        case .waitingForStanding:
            if current.standing > 0 { notifyReadyToStand() }
        case .standing:
            stopStandReminders()
        case .done:
            metrics = result
            if result?[.laying] == nil || result?[.standing] == nil {
                notice = "Test marked. Too few RR intervals for a comparison."
            }
            finish()
            return
        case .cancelled:
            notice = "Test cancelled because standing was not confirmed within five minutes."
            finish()
            return
        case .laying, .cooldown:
            break
        }
        scheduleNextStage()
    }

    private func finish() {
        timer?.invalidate()
        timer = nil
        stopStandReminders()
        locationManager?.delegate = nil
        locationManager = nil
        location = nil
        markStage = nil
        test = nil
    }

    func locationManager(_ manager: CLLocationManager, didUpdateLocations locations: [CLLocation]) {
        guard manager === locationManager, let last = locations.last else { return }
        location = LocationSample(location: last)
    }

    func locationManager(_ manager: CLLocationManager, didFailWithError error: Error) {
        CustomLogger.log("[HRV] Location unavailable: \(error.localizedDescription)")
    }

    private func notifyReadyToStand() {
        let content = UNMutableNotificationContent()
        content.title = "Time to Stand Up"
        content.body = "Please stand now for your HRV measurement."
        content.sound = .default
        let request = UNNotificationRequest(identifier: notificationID, content: content, trigger: nil)
        UNUserNotificationCenter.current().add(request) { error in
            if let error { CustomLogger.log("[HRV] Stand reminder failed: \(error)") }
        }

        let utterance = AVSpeechUtterance(string: content.body)
        utterance.pitchMultiplier = 1.1
        do {
            let session = AVAudioSession.sharedInstance()
            try session.setCategory(.playback, options: [.duckOthers])
            try session.setActive(true)
        } catch {
            CustomLogger.log("[HRV] Audio session error: \(error)")
        }
        speech.delegate = self
        speech.speak(utterance)
        let impact = UIImpactFeedbackGenerator(style: .heavy)
        impact.impactOccurred()
        standReminder = Timer.scheduledTimer(withTimeInterval: 1, repeats: true) { _ in
            impact.impactOccurred()
        }
    }

    private func stopStandReminders() {
        guard standReminder != nil else { return }
        standReminder?.invalidate()
        standReminder = nil
        speech.stopSpeaking(at: .immediate)
        let center = UNUserNotificationCenter.current()
        center.removePendingNotificationRequests(withIdentifiers: [notificationID])
        center.removeDeliveredNotifications(withIdentifiers: [notificationID])
    }

    func speechSynthesizer(_ synthesizer: AVSpeechSynthesizer, didFinish utterance: AVSpeechUtterance) {
        releaseAudioSession()
    }

    func speechSynthesizer(_ synthesizer: AVSpeechSynthesizer, didCancel utterance: AVSpeechUtterance) {
        releaseAudioSession()
    }

    private func releaseAudioSession() {
        do {
            try AVAudioSession.sharedInstance().setActive(false, options: .notifyOthersOnDeactivation)
        } catch {
            CustomLogger.log("[HRV] Audio session deactivation error: \(error)")
        }
    }
}
