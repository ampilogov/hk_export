import SwiftUI

/// Render a scaled workout timeline with a break at each loss of telemetry.
struct TreadmillCharts: View {
    let points: [TreadmillPoint]
    let detailed: Bool

    private struct Line {
        let title: String
        let color: Color
        let value: (TreadmillPoint) -> Double?
        init(_ title: String, _ color: Color, _ value: @escaping (TreadmillPoint) -> Double?) {
            self.title = title
            self.color = color
            self.value = value
        }
    }

    var body: some View {
        VStack(alignment: .leading, spacing: 16) {
            if detailed {
                plot("Distance · m", [Line("Integrated", .teal, \.integrated), Line("Device", .orange, \.distance)])
                plot("Ascent · m", [Line("Speed", .teal, \.climb), Line("Distance", .indigo, \.distanceClimb),
                                     Line("Device", .orange, \.ascent)])
                plot("Packet spacing · s", [Line("FTMS", .teal, \.spacing)])
            } else {
                plot("Speed · mph", [Line("Measured", .teal) { $0.speed / 1.609344 },
                                     Line("Requested", .orange) { $0.targetSpeed.map { $0 / 1.609344 } }])
                plot("Incline · %", [Line("Reported", .teal, \.incline), Line("Est.", .indigo, \.estimatedGrade),
                                     Line("Target", .orange, \.targetGrade)])
            }
            Text("Full workout · gaps indicate missing readings").font(.caption2).foregroundStyle(.secondary)
        }.padding(detailed ? 0 : 16).background(.background, in: RoundedRectangle(cornerRadius: 18))
    }

    private func plot(_ title: String, _ lines: [Line]) -> some View {
        let values = lines.flatMap { points.compactMap($0.value) }
        let low = min(values.min() ?? 0, 0)
        let high = max(1, values.max() ?? 1)
        return VStack(alignment: .leading, spacing: 4) {
            Text(title).font(.subheadline.bold())
            HStack {
                ForEach(lines.indices, id: \.self) { i in
                    let line = lines[i]
                    Text(line.title + " " + (points.last.flatMap(line.value).map { String(format: "%.1f", $0) } ?? "—"))
                        .foregroundStyle(line.color)
                }
            }.font(.caption2.monospacedDigit()).minimumScaleFactor(0.75)
            Canvas { context, size in
                for i in 0...4 {
                    let y = size.height * CGFloat(i) / 4
                    var grid = Path()
                    grid.move(to: .init(x: 0, y: y))
                    grid.addLine(to: .init(x: size.width, y: y))
                    context.stroke(grid, with: .color(.secondary.opacity(0.15)))
                }
                for (index, line) in lines.enumerated() {
                    var path = Path()
                    var segment: Int?
                    for point in points {
                        guard let value = line.value(point) else { segment = nil; continue }
                        let xy = CGPoint(x: size.width * points.position(of: point),
                                         y: size.height * (high - value) / (high - low))
                        if segment == point.segment { path.addLine(to: xy) } else { path.move(to: xy) }
                        segment = point.segment
                    }
                    context.stroke(path, with: .color(line.color),
                                   style: StrokeStyle(lineWidth: 2, dash: index == 0 ? [] : [5, 3]))
                }
            }.frame(height: 84)
        }
    }
}
