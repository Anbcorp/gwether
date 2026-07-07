# gwether

go tool to read temperatures from mqtt and inject in rrd files

## modes

1. `--inject` listen to events and push into rrd files
  a. `--broker` mqtt server
  b. `--mfstation <id>` also fetch Official MeteoFrance station temp
(can be set multiple time)
2. `--graph` For each `.rrd` file, generate graphs periodically
  a. `--refresh` graphs refresh period in seconds

## RRD files

data source temp_C (GAUGE, °C, range -99 to 99) with 60s step, and 5 RRAs:

| RRA | CF | step | rows | covers |
|-----|----|------|------|--------|
| 0 | LAST | 1 min | 2880 | 2 days |
| 1 | AVERAGE | 30 min | 84 | 42 hours |
| 2 | AVERAGE | 1 hour | 720 | 30 days |
| 3 | MIN | 1 day | 730 | 2 years |
| 4 | MAX | 1 day | 730 | 2 years |

## Temperature sources

I use random 433MHz appliances that I gathered years ago, and read their values using a cubieboard, a RTL-SDR dongle and inject the values in a MQTT server. (not part of this project)

This project however, can also get the temperatures from official MeteoFrance stations, using their public api.

