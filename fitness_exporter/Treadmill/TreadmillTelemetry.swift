import Foundation

enum TreadmillPacket: Equatable {
    case measurement(speed: Double, incline: Double?, distance: Int?, elapsed: Int?, ascent: Int?)
    case steps(Int)
    case runningSteps(Int), vendorPause(Int)
    case summary(Int)
    case countdown, paused, stopped
    case targetSpeed(Double), targetGrade(Double)

    static func decode(_ characteristic: String, _ data: Data) -> Self? {
        let b = Array(data)
        func word(_ i: Int) -> Int { Int(b[i]) | Int(b[i+1]) << 8 }
        switch characteristic {
        case "2ADA":
            switch b {
            case [4]: return .countdown
            case [1], [2, 1], [3]: return .stopped
            case [2, 2]: return .paused
            default:
                guard b.count == 3 else { return nil }
                if b[0] == 5 { return .targetSpeed(Double(word(1)) / 100) }
                if b[0] == 6 { return .targetGrade(Double(Int16(truncatingIfNeeded: word(1))) / 10) }
                return nil
            }
        case "FFF1":
            guard b.count >= 5, b.first == 2, b.last == 3,
                  b.dropFirst().dropLast(2).reduce(0, ^) == b[b.count-2] else { return nil }
            switch (b[1], b[2], b.count) {
            case (0x51, 0, 5): return .stopped
            case (0x51, 2, 6): return .countdown
            case (0x51, 3, 17): return .runningSteps(word(11))
            case (0x51, 10, 17): return .vendorPause(word(11))
            case (0x52, 0, 14): return .summary(word(9))
            default: return nil
            }
        case "2ACD":
            guard b.count >= 2 else { return nil }
            let flags = word(0)
            // TM12GY extension. Retain the full payload in the log even if the high byte changes.
            if flags == 0x2001, b.count == 5, b[4] == 0 { return .steps(word(2)) }
            guard flags & 0xe001 == 0, b.count >= 4 else { return nil }
            var i = 4
            var distance, elapsed, ascent: Int?
            var incline: Double?
            for (index, size) in [2, 3, 4, 4, 1, 1, 5, 1, 1, 2, 2, 4].enumerated() {
                let bit = index + 1
                guard flags & (1 << bit) != 0 else { continue }
                guard i + size <= b.count else { return nil }
                switch bit {
                case 2:
                    let value = word(i) | Int(b[i+2]) << 16
                    if value < 0xffffff { distance = value }
                case 3:
                    if word(i) != 0x7fff { incline = Double(Int16(truncatingIfNeeded: word(i))) / 10 }
                case 4:
                    if word(i) != 0xffff { ascent = word(i) }
                case 10:
                    if word(i) != 0xffff { elapsed = word(i) }
                default: break
                }
                i += size
            }
            guard i == b.count, word(2) != 0xffff else { return nil }
            return .measurement(speed: Double(word(2)) / 100, incline: incline, distance: distance,
                                elapsed: elapsed, ascent: ascent)
        default: return nil
        }
    }
}

struct TreadmillSettingsSnapshot: Codable, Equatable {
    let speed: Double
    let grade: Double
}

struct TreadmillWalk: Codable {
    let id: UUID
    let start: Date
    var settled: TreadmillSettingsSnapshot?
    var beforePause: TreadmillSettingsSnapshot?
    var activeSeconds = 0.0
    var end: Date
    var device: TreadmillDevice?
    var elapsed = 0
    var distance: Int?
    var ascent: Int?
    var integrated = 0.0
    var climb = 0.0
    var estimatedGrade: Double?
    // TM12GY reported 0 to 15% in ~3 s. The operator observed roughly twice
    // that rise time. Apply this estimate only on the way up, never to controls.
    private static let risePerSecond = 15.0 / 6.0
    var distanceClimb = 0.0
    var gaps = 0
    var partial = false
    var intervals: [TreadmillHealthInterval] = []

    init(start: Date) {
        self.id = UUID()
        self.start = start
        end = start
    }

    mutating func observe(distance: Int?, elapsed: Int?, ascent: Int?, grade: Double?) {
        // A stop can clear the counters before the status indication arrives.
        if let elapsed { self.elapsed = max(self.elapsed, elapsed) }
        if let distance {
            if let last = self.distance, distance > last, let grade {
                distanceClimb += Double(distance - last) * Self.verticalFraction(grade)
            }
            self.distance = max(self.distance ?? 0, distance)
        }
        if let ascent { self.ascent = max(self.ascent ?? 0, ascent) }
    }

    private static func verticalFraction(_ grade: Double) -> Double {
        max(0, grade) / hypot(100, grade)
    }

    // Only adjacent observations can support interpolation. A gap is never a pause
    // command, nor evidence that the belt continued at the previous speed.
    mutating func integrate(from previous: TreadmillReading, to current: TreadmillReading) {
        let dt = current.time - previous.time
        guard dt > 0, previous.speed > 0 else { estimatedGrade = nil; return }
        guard dt <= 2 else { estimatedGrade = nil; gaps += 1; partial = true; return }
        let meters = (previous.speed + current.speed) * dt / 7.2
        integrated += meters
        activeSeconds += dt
        var gain: Double?
        if let a = estimatedGrade ?? previous.grade, let reported = current.grade {
            let b = min(reported, a + Self.risePerSecond * dt)
            estimatedGrade = b
            gain = (previous.speed * Self.verticalFraction(a) + current.speed * Self.verticalFraction(b)) * dt / 7.2
            climb += gain ?? 0
        } else {
            estimatedGrade = nil
            partial = true
        }
        let begin = previous.date.timeIntervalSince(end) > 0.25 ? previous.date : end
        end = begin.addingTimeInterval(dt)
        // Coalesce adjacent samples into short HealthKit intervals, never across pauses.
        if let last = intervals.last, last.end == begin, begin.timeIntervalSince(last.start) < 5,
           (last.elevation == nil) == (gain == nil) {
            intervals.removeLast()
            intervals.append(.init(start: last.start, end: end,
                                   distance: (last.distance ?? 0) + meters,
                                   elevation: last.elevation.flatMap { old in gain.map { old + $0 } }))
        } else {
            intervals.append(.init(start: begin, end: end, distance: meters, elevation: gain))
        }
    }

    var health: TreadmillHealthWorkout {
        // The device counter advances in coarse increments and can lose fractional
        // distance across setting changes. Use identical increments in Health and the UI.
        TreadmillHealthWorkout(id: id, start: start, end: end, intervals: intervals,
                               effort: nil, device: device)
    }
}

struct TreadmillReading {
    let time: TimeInterval
    let date: Date
    let speed: Double
    let grade: Double?
}

struct TreadmillPoint: Identifiable {
    let id: TimeInterval
    let speed: Double
    let incline: Double?
    let estimatedGrade: Double?
    let distance: Double?
    let integrated: Double
    let ascent: Double?
    let climb: Double
    let distanceClimb: Double
    let targetSpeed: Double?
    let targetGrade: Double?
    let spacing: Double?
    let segment: Int
}

extension Array where Element == TreadmillPoint {
    var chartDuration: Double { Swift.max(0, (last?.id ?? 0) - (first?.id ?? 0)) }

    func position(of point: TreadmillPoint) -> Double {
        guard let first, chartDuration > 0 else { return 0 }
        return (point.id - first.id) / chartDuration
    }
}
