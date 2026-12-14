# TM12GY Bluetooth API

Tested December 10, 2026 with macOS CoreBluetooth and one attended treadmill. Device Information identifies the FitShow FS-BT-F5 module, firmware v1.7.0, hardware V1.0.0 and software V1.0.7. The observer confirmed belt movement, a visible incline change and a stop. The exact physical grade was not measured. This session used the same BLE procedures available to an iPhone client. iOS foreground, background and restoration behavior still need device testing.

## Connection and control

Scan for Fitness Machine Service (FTMS, 1826), select the user's treadmill, connect and discover characteristics. This unit advertises TM12GY, 1826 and FFF0. Subscribe to Treadmill Data (2ACD), Fitness Machine Status (2ADA) and Control Point indications (2AD9). Wait for subscription confirmation before requesting control. Send one control-point write with response at a time. Match the indication to the outstanding opcode. A GATT write completion confirms transport delivery. The separate indication reports the procedure outcome. Track measured speed and incline independently of target settings.

| Procedure exercised in order | Write to 2AD9 (hex) | Indication | Evidence |
|---|---|---|---|
| Request Control | 00 | 80 00 01 | Granted in two separate connections |
| Set minimum speed while stopped | 02 60 00 | 80 02 01 | Status 05 60 00, later measured 0.96 km/h |
| Start | 07 | 80 07 01 | Status 04 appeared twice during startup. Belt moved after a delay |
| Set incline to 1% | 03 0A 00 | 80 03 01 | Status 06 0A 00. Running telemetry changed from 0 to 1% |
| Return to level | 03 00 00 | 80 03 01 | Status 06 00 00. Final measured incline was zero |
| Stop | 08 01 | 80 08 01 | Status 02 01 about 2.6 seconds after acknowledgement. Final measured speed was zero |

All multibyte FTMS values here use little endian. Speed targets use unsigned hundredths of km/h. Incline uses signed tenths of one percent. Result format is 80, requested opcode, result. Standard result codes are 01 success, 02 unsupported opcode, 03 invalid parameter, 04 operation failed and 05 control not permitted. Only success was observed. On timeout or disconnect, mark control and motion state unknown. Reconnect, subscribe again and wait for fresh telemetry. Acquire control on user request. Never replay a pending start on reconnect.

## Capabilities and ranges

| Read characteristic | Raw hex | Interpretation |
|---|---|---|
| 2ACC machine and target features | DC560000 0F000000 | Two 32-bit masks. Target bits claim speed, incline, resistance and power. Only speed and incline were exercised |
| 2AD4 speed | 6000 6302 0A00 | Min 0.96, max 6.11, step 0.10 km/h. Maximum is off the minimum-based grid |
| 2AD5 incline | 0000 9600 0A00 | 0–15%, step 1% |
| 2AD7 heart-rate range | 0000 FA00 0100 | Six bytes. Unexpected length for three 8-bit heart-rate values. Preserve raw |
| 2AD8 power range | 0000 E703 0100 | 0–999 W in 1 W steps. Target power unverified |
| 2AD3 training status | ASCII FS-Update_1.0 | Unexpected read payload. Use 2ADA and measured data for workout state |

The machine-feature mask 0x000056DC sets bits 2, 3, 4, 6, 7, 9, 10, 12 and 14. These declare total distance, inclination, elevation gain, step count, resistance level, energy, heart rate, elapsed time and power measurement. A feature bit alone specifies neither the packet layout nor the source of a measurement. For example, the captured 19-byte packets carried no power or elevation-gain field. No separate Running Speed and Cadence service (1814) appeared in discovery.

## Telemetry decoding

Two 2ACD layouts alternated, each about twice a second. Use the flags and bounds-check every field. The following zero-based offsets apply to the observed 19-byte layout only.

| Offsets | 1% running sample | Meaning |
|---|---|---|
| 0–1 | 8C 05 | Flags 0x058C |
| 2–3 | 60 00 | Speed 0.96 km/h |
| 4–6 | 00 00 00 | Total distance, unsigned 24-bit metres |
| 7–8 | 0A 00 | Incline 1.0% |
| 9–10 | FF 7F | Ramp angle unavailable |
| 11–12 | 00 00 | Total energy, kcal |
| 13–15 | FF FF FF | Hourly and per-minute energy unavailable |
| 16 | 00 | Heart rate field, no usable pulse |
| 17–18 | 05 00 | Elapsed time 5 s |

The short packet was 01 20 00 00 00. Its More Data flag omits instantaneous speed. Treat the three trailing bytes as a vendor extension. See the field comparison below. Do not overwrite the last measured speed with zero when it arrives. The separate heart-rate measurement (180D/2A37) delivered 00 00 at idle. Elapsed time reset after stop, so preserve the final running sample for workout history.

[Back to Treadmill](../Treadmill.md)
