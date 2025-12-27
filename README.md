# Multi WAN Speed Test Web Interface

Quickly test the speed of multiple network interfaces using [iperf3](https://iperf.fr).

![screenshot](screenshot.jpg)

### Configuration

Create `defaults.json`:
```
{
  "server": "example.org",
  "interfaces": [
    "eth0",
    "eth0",
    "wifi0"
  ]
}
```
