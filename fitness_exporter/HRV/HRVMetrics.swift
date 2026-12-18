import Foundation

/// The raw values are SensorBag v1 stage markers, also read by Overfit.
enum HRVStage: String, Codable {
    case preLaying
    case laying
    case waitingForStanding
    case standing
    case cooldown
    case done
    case cancelled
}

struct StageMetrics {
    let rmssd: Double
    let meanHR: Double
}

/// Keep only the two RR windows needed for the on-device summary. This state
/// belongs to the test and survives rotation of the continuous recording file.
struct OrthostaticMeasurement {
    private struct Window {
        var start: Date?
        var end: Date?
        var intervals: [TimeInterval] = []

        mutating func append(_ interval: TimeInterval, endingAt beat: Date) {
            guard let start, beat >= start, beat < (end ?? .distantFuture) else { return }
            intervals.append(interval)
        }

        var metrics: StageMetrics? {
            guard intervals.count >= 2 else { return nil }
            return HRVMetricsCalculator.metrics(from: intervals)
        }
    }

    private var laying = Window()
    private var standing = Window()

    mutating func mark(_ stage: HRVStage, at date: Date) {
        switch stage {
        case .laying: laying.start = date
        case .waitingForStanding: laying.end = date
        case .standing: standing.start = date
        case .cooldown: standing.end = date
        case .preLaying, .done, .cancelled: break
        }
    }

    mutating func append(_ batch: HRSamples, receivedAt date: Date) {
        // Packets can straddle a transition. Match Overfit by counting each
        // beat end in [start, end), anchored to the newest beat in its packet.
        var end = date
        var beats: [(TimeInterval, Date)] = []
        for sample in batch.samples.reversed() {
            for rr in sample.rrIntervals.reversed() where rr.isFinite && rr > 0 {
                beats.append((rr, end))
                end = end.addingTimeInterval(-rr)
            }
        }
        for (rr, beat) in beats.reversed() {
            laying.append(rr, endingAt: beat)
            standing.append(rr, endingAt: beat)
        }
    }

    var metrics: [HRVStage: StageMetrics] {
        var result: [HRVStage: StageMetrics] = [:]
        result[.laying] = laying.metrics
        result[.standing] = standing.metrics
        return result
    }
}

/// Utility for computing HRV metrics.
class HRVMetricsCalculator {
    static func rmssd(_ rr: [Double]) -> Double {
        guard rr.count > 1 else { return 0 }
        let diffs = zip(rr.dropFirst(), rr).map { (cur, prev) -> Double in
            let diff = (cur - prev) * 1000
            return diff * diff
        }
        let meanSquare = diffs.reduce(0, +) / Double(diffs.count)
        return sqrt(meanSquare)
    }

    static func meanHeartRate(_ rr: [Double]) -> Double {
        guard !rr.isEmpty else { return 0 }
        return 60.0 * Double(rr.count) / rr.reduce(0, +)
    }

    static func metrics(from rr: [Double]) -> StageMetrics {
        StageMetrics(rmssd: rmssd(rr), meanHR: meanHeartRate(rr))
    }
}
