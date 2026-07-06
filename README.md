# gwether

go tool to read mqtt temp from 433Mhz appliance and inject in rrd files

## modes

1. `--inject` listen to events and push into rrd files
  a. `--broker` mqtt server
  b. `--mfstation <id>` also fetch Official MeteoFrance station temp
(can be set multiple time)
2. `--graph` For each `.rrd` file, generate graphs periodically
  a. `--refresh` graphs refresh period in seconds
