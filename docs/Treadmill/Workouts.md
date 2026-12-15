# Workouts and recordings

## Pairing and recovery

Wake the treadmill with its remote. Choose **Pair treadmill** the first time, then **Connect** on later visits. A connection previews the machine without creating a recording. The preview disconnects after 45 seconds, on leaving the tab or when the app goes into the background. While idle, the app remembers the pairing without scanning or connecting.

Tap **Start workout** to start the belt at minimum speed. If the belt is already moving, **Record current walk** starts recording from that point without issuing a motion command. A paused machine offers **Resume and record**. Use only one app to start the recording. Both builds use the same explicit workflow.

The app reconnects during a recording, including pauses. A recovered checkpoint for the paired treadmill reopens its existing recording. No motion commands are replayed. A remote start alone and counter resets cannot create workouts. Background delivery depends on iOS, Bluetooth availability and the treadmill advertising.

On reconnect, the app waits for comparable counters. If elapsed time or distance has gone backwards, the app disconnects unless a stop and zero speed are both confirmed. Use **End recording** to save the existing intervals. The treadmill has no known session ID. If the app misses a stop and both counters on a later walk have already caught up, it cannot distinguish that walk from a continuation.

If the signal is lost or the display lags, check the console and use the physical remote. **End recording** saves the observed intervals and disconnects without sending a belt command. It is also available in diagnostics. Finish the current recording before power cycling. The idle screen shows the last completed walk. Use the chart button during a walk to inspect trends and connection status.

## Recording format and upload

The [schema](../../fitness_exporter/Treadmill/Treadmill.proto) describes one gzip-compressed Protobuf Recording per published file. Generate bindings with SwiftProtobuf 1.30.0. Each new paired recording includes a device snapshot with name and Core Bluetooth UUID, including after rotation. Manufacturer, model, serial number and firmware, hardware and software revisions are optional observations from service 180A. Keep the raw values. Treat the peripheral UUID as local to the sender, not a global hardware serial. Older files may only carry the UUID on the connected event. Treat unknown kinds and fields as forward-compatible. Keep field numbers stable and reserve retired numbers. Decode bytes by service and characteristic together. Repeated timestamps or values are valid. Wall time may change, and monotonic time restarts on reboot.

Private journals, checkpoints and Health handoffs live under `Application Support/Treadmill/Sessions`. Files from the previous automatic recorder stay outside recovery. Completed files appear in `Documents/Treadmill/Recordings` on workout end or journal recovery. Select that folder in [Upload](../Upload.md) to queue new files automatically. An effort action entered after finalization can be in a separate file. Every new event carries the workout UUID. Startup commands and raw packets are buffered until motion is confirmed. A failed start publishes nothing. A damaged journal is retained privately while recoverable frames are published. Recovery cannot retrieve undelivered Bluetooth packets.

Telemetry remains raw. The dashboard and Health workout use the same active intervals, speed integral and estimated positive ascent. The app integrates adjacent readings up to two seconds apart and leaves longer gaps uncovered. Diagnostics shows independent distance and ascent counters.

## Heart rate and controls

Connect a supported Bluetooth heart-rate sensor in HRV. Treadmill shows its latest positive reading for up to five seconds while connected. A sensor reporting lost contact clears the reading. The treadmill writer does not create a second heart-rate stream.

The app requests all notifications and indications on Fitness Machine (1826) and FitShow (FFF0), including training status (2AD3) and vendor status (FFF1). Diagnostics shows the subscribed IDs. The recordingRequested event lists the feeds active at Start. Subscription changes during a walk are recorded. Every received packet is stored before live decoding, including duplicate and unrecognized payloads. Gzip compression is lossless. Bluetooth delivery still depends on the device and link.

Only FTMS measurements, machine status and control responses are required for control. A validated FitShow pause can clarify an ambiguous stationary reading. FitShow idle alone cannot end a walk. The app avoids the active FFF2 summary query and the treadmill heart-rate service, both of which interrupted telemetry in testing.

During a countdown, speed can reflect a target before the belt moves. The app waits for adjacent moving samples and a nonzero elapsed counter when available during countdown. Raw startup frames are retained for analysis even when excluded from the live totals.

The large buttons adjust incline by 1% and speed by 0.1 mph. The incline presets are 0, 5, 10 and 15%. Speed presets default to 1.2, 1.5, 1.8 and 2.1 mph. Change them in **Settings → Treadmill**. Pause keeps the recording open. Resume sends start alone. If the previous steady speed or incline differs, explicit controls offer to set each independently. No motion commands are restored after a disconnect.

## HealthKit and effort

Finish requests stop. If control is delayed or the belt keeps moving, use the physical remote. After a confirmed stop from either controller the app queues an indoor walk for Health immediately if it has active intervals. It includes pause events, walking distance and elevation metadata on the workout and distance samples. The app writes no calories, cadence or steps.

Choose effort from 1 to 10 and tap **Done**. The app stores the rating locally and links it to the saved Health workout by UUID. The oldest unrated walk reappears across launches and blocks a new app start until rated. **Later** keeps Settings available. Return using **Rate last walk**. Failed saves and links retry on foreground entry. The server upload queue is independent of Health authorization.

[Back to Treadmill](../Treadmill.md)
