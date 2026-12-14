# Workouts and recordings

## Pairing and recovery

Pair once by confirming the advertised TM12GY. The app remembers the Core Bluetooth identity, maintains a pending connection and opts into restoration. Background delivery depends on iOS, Bluetooth availability and the treadmill advertising. Reopen the app after force quit. In the foreground a stalled connection triggers a fresh scan for the remembered identifier. Retry forces another scan without forgetting the treadmill. Open the chart icon for connection diagnostics. The main tab keeps controls and measurements visible while disconnected. The graphs scale from the start of the workout, periodically thinning older points to bound memory. Pauses remain on the time axis. The chart icon opens the larger comparisons, connection details and alerts. A connection loss does not signal a stop. If the first two moving measurements on reconnect both show less elapsed time and less distance than the checkpoint, the app closes the interrupted walk and starts a separate one. A restart during a gap can remain indistinguishable from a resume if the counters have already caught up or distance was still zero. Use physical controls if the display reports unknown state. Diagnostics can close an abandoned disconnected session locally without commanding the belt. This saves the available intervals to Health.

## Recording format and upload

The [schema](../../fitness_exporter/Treadmill/Treadmill.proto) describes one gzip-compressed Protobuf Recording per published file. Generate bindings with SwiftProtobuf 1.30.0. Each new paired recording includes a device snapshot with name and Core Bluetooth UUID, including after rotation. Manufacturer, model, serial number and firmware, hardware and software revisions are optional observations from service 180A. Keep the raw values. Treat the peripheral UUID as local to the sender, not a global hardware serial. Older files may only carry the UUID on the connected event. Treat unknown kinds and fields as forward-compatible. Keep field numbers stable and reserve retired numbers. Decode bytes by service and characteristic together. Repeated timestamps or values are valid. Wall time may change, and monotonic time restarts on reboot.

Application Support/Treadmill/Working journals are private. Completed files appear in `Documents/Treadmill/Recordings` on workout end, disconnect or orphan recovery. Select that folder in [Upload](../Upload.md) to queue new files automatically. An effort action entered after finalization can be in a separate file. Join using workout UUID when present. Pre-motion events can precede assignment of the UUID. A damaged journal is retained privately while recoverable frames are published. Recovery cannot retrieve undelivered Bluetooth packets.

Telemetry remains raw. The dashboard and Health workout use the same active intervals, speed integral and estimated positive ascent. The app integrates adjacent readings up to two seconds apart and leaves longer gaps uncovered. Diagnostics shows independent distance and ascent counters.

## Heart rate and controls

Connect a supported Bluetooth heart-rate sensor in HRV. Treadmill shows its latest positive reading for up to five seconds while connected. A sensor reporting lost contact clears the reading. The treadmill writer does not create a second heart-rate stream.

Fresh starts request the minimum speed before start. Resume sends start alone. If the previous steady speed or incline differs, explicit controls offer to set each independently. No motion commands are restored after a disconnect.

## HealthKit and effort

Finish sends stop immediately. After a confirmed stop from either controller the app queues an indoor walk for Health immediately if it has active intervals. It includes pause events, walking distance and elevation metadata on the workout and distance samples. The app writes no calories, cadence or steps.

Choose effort from 1 to 10 and tap **Done**. The app stores the rating locally and links it to the saved Health workout by UUID. The oldest unrated walk reappears across launches and blocks a new app start until rated. A remote start still records and leaves pause and stop available. Failed saves and links retry on foreground entry. The server upload queue is independent of Health authorization.

[Back to Treadmill](../Treadmill.md)
