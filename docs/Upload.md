# File uploads

The upload queue sends every visible regular file directly inside a configured folder to the server, regardless of name or format. Keep unrelated files elsewhere. Hidden upload history and nested directories stay local.

Choose **Upload → Add Directory** for each folder you want to upload. Select `continuous` for continuous SensorBags, `orthostatic` for HRV tests and `Treadmill/Recordings` for [finished walks](Treadmill/Workouts.md#recording-format-and-upload). Use **Upload All** to send existing files.

Removing a folder keeps the files and upload history. Transfers already in progress may finish.

[Source](../fitness_exporter/Upload/) · [UploadCore.swift](../fitness_exporter/Upload/UploadCore.swift)
