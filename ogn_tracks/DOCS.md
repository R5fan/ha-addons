# Glidar

Listens to the Open Glider Network (the same live data as live.glidernet.org) and stores the track of every
glider and tow plane in your regions. The Veronica and Benelux thermal maps use it to show a plane's whole
flight of the day, even if your phone only opened the map later.

## Options

| Option | Default | Meaning |
|---|---|---|
| `regions` | Veronica 500 km, Benelux 300 km | One line per area: `latitude,longitude,radius_km` |
| `aircraft_types` | `1, 2` | OGN types to keep: 1 glider, 2 tow plane, 3 helicopter, 6 hang glider, 7 paraglider, 8 powered aircraft |
| `min_interval_s` | `4` | Keep at most one point per aircraft every N seconds |
| `retention_days` | `30` | Delete points older than this |
| `cors_origin` | `*` | Which websites may read the data. Set to `https://r5fan.github.io` to allow only your maps |
| `ssl` | `false` | Serve HTTPS directly using certificates in `/ssl` (e.g. from the Let's Encrypt or DuckDNS add-on) |
| `certfile` / `keyfile` | `fullchain.pem` / `privkey.pem` | Certificate file names inside `/ssl` |
| `adsb` | `true` | Also record gliders from ADS-B (the free adsb.lol network), to fill gaps where OGN has no coverage |
| `adsb_poll_s` | `30` | How often to look whether adsb.lol should be asked, in seconds; with a feeder key also how often an area with ADS-B gliders is asked |
| `adsb_key` | empty | Your adsb.lol API key, if you have one. Without a key adsb.lol answers 500 requests a day, with a free key on request 1,000, with a feeder key (you run a receiver for them) 7,200. Keys: https://adsb.lol/mmb and https://adsb.lol/request |
| `receiver` | `true` | Use your own ADS-B receiver: the Aviation Feeder add-on on this Home Assistant is found by itself. Its gliders are recorded; other aircraft are shown on Glidar under "Other aircraft", with the last hour of their track, and not stored |
| `receiver_url` | empty | Only if your receiver is not found, or runs elsewhere: its address, for example `http://192.168.1.20:8504` (any readsb / tar1090) |
| `phone` | `true` | Accept positions from pilots' phones running Traccar Client (see below) |
| `admin_key` | empty | Optional: if set, the tracker page asks for it before changes |
| `phone_key` | empty | Optional: if set, phones must add `?key=…` to the server URL |
| `backup_url` | empty | On the main server: public address of a backup server (see below) |
| `primary_url` | empty | On a backup server: public address of the main server (see below) |
| `auto_update` | `true` | On a backup server: update this add-on by itself when the main server runs a newer version. On demand: `/api/selfupdate?key=<admin key>` |
| `sat` | `true` | Prepare the Meteosat cloud pictures for Glidar ("Clouds on map" and "Live satellite") |
| `sat_regions` | Namibia 650 km, Benelux 330 km | Areas for the cloud pictures: `latitude,longitude,radius_km`. The main server keeps all daylight pictures of yesterday and today on disk for replay (about 0.5 to 1 GB) |
| `photo` | `true` | Keep the tiles of the hi-res photo background (EOX Sentinel-2 cloudless, CC BY-NC-SA 4.0) for the areas in `regions`. Fetched slowly ahead: the whole area up to zoom 11, 40 km around its centre up to zoom 14, about 1 GB; the rest when somebody looks at it. Not on a backup server, and left out of Home Assistant backups |
| `photo_max_mb` | 4000 | At most this much disk space for the photo tiles. Nothing is stored either when less than 3 GB of the disk is free |

Pilots who set "no tracking" in their FLARM or in the OGN device database are never stored. Registrations
and competition numbers are only shown for devices that allow identification.

## HTTPS is required

The maps are served over HTTPS from GitHub, and browsers block them from reading a plain `http://` address.
Pick one:

1. **Cloudflare Tunnel add-on** (no port forwarding): add a public hostname, e.g. `tracks.example.com`,
   pointing to `http://homeassistant:8099`.
2. **DuckDNS + Let's Encrypt**: you already have certificates in `/ssl`. Set `ssl: true`, forward a port on
   your router (e.g. 8099) to your Home Assistant machine, and use `https://yourname.duckdns.org:8099`.
3. **NGINX Proxy Manager add-on**: add a proxy host for `homeassistant:8099` with a certificate.

Nabu Casa remote access only forwards Home Assistant itself, not add-on ports, so it does not work for this.

## Connecting the map

Open the map once with your server address added, for example:

`https://r5fan.github.io/Veronica-thermals/test/?trk=https://tracks.example.com`

The address is remembered on that device. Use `?trk=off` to forget it.

## API

| Request | Returns |
|---|---|
| `/` | Status page |
| `/api/status` | Connection state and counters |
| `/api/tracks?ids=DDA5BA,4B1886&from=<ms>&to=<ms>&since=<ms>&step=<s>&bbox=s,w,n,e` | Tracks of several aircraft |
| `/api/track/DDA5BA?from=<ms>` | One aircraft |
| `/api/igc/DDA5BA?from=<ms>` | One aircraft as an IGC file (OGN data, not a signed flight recorder file) |
| `/api/heat?site=alps&vw=alt\|src&per=all` | The finished thermal heatmap of one of Glidar's areas: flights that passed and flights that climbed, per 1 km cell; `&climbs=1` gives the climbs themselves |
| `/api/aircraft?bbox=s,w,n,e` | Aircraft other than gliders that your own ADS-B receiver hears now; `/api/aircraft/4CA295` gives one with the last hour of its track |
| `/api/sat/info?la=&lo=` | Newest Meteosat time for the area around that point |
| `/api/sat?mode=clouds\|photo&bbox=s,w,n,e&w=&h=[&t=]` | Cloud picture for that box: `clouds` only the clouds (WebP with transparency), `photo` the whole picture (JPEG). The box actually covered is in the `X-Sat-Bbox` header |

Times are Unix milliseconds. IDs are the 6-character FLARM/OGN address.


## Backup server

A second Home Assistant on another network can keep live tracks going when the main server is down.

1. On the second Home Assistant, add this repository and install the add-on.
2. Give it its own public HTTPS address (for example `tracks2.glidar.org` with its own Cloudflare tunnel).
3. In its options set `primary_url` to the main server's address (e.g. `https://tracks.glidar.org`) and `admin_key` to the **same** key as the main server.
4. On the main server set `backup_url` to the backup's address and restart it.

The backup records OGN and ADS-B itself, copies satellite trackers and phones (with their recent positions) from the main server every 2 minutes and polls the satellite trackers itself. It makes no statistics or heatmap data. Glidar learns the backup's address from the main server and switches to it on its own when the main server stops answering, then switches back. Phones keep sending to the main server; Traccar Client buffers positions while the main server is down and sends them when it is back.

## Phones as trackers (Traccar Client)

Where OGN has no receivers, a pilot's phone can fill the gaps. The free Traccar Client app (Android, iPhone)
sends its GPS position in the background and keeps positions while there is no mobile reception, sending them
when there is. Pilots set the app's server URL to `https://<your track server>/api/phone` and the device
identifier to their glider's registration or FLARM ID: the phone points then join that glider's OGN track.
Any other identifier gets a track of its own under that name. A setup page for pilots is at `/phone`.

Only positions inside your `regions`, at most 3 days old and with GPS accuracy better than 150 m are kept.

## SPOT trackers

SPOT devices (Gen3, Gen4, SPOT X, Trace) are added the same way as Garmin MapShare links: in Glidar's menu
(Garmin inReach / SPOT → Add) or in the `mapshare` option. Instead of a MapShare link, give the device's
**XML feed ID** (32 characters; create it in your SPOT account under Settings & Billing → XML Feed, with
"Make XML page public" on, or add its password after a comma). SPOT feeds are read at most every 2.5 minutes,
as SPOT asks. SPOT plans include tracking, so pilots can leave it on for the whole flight at no extra cost.

## Tracker page

`/admin` on the track server lists every satellite tracker (Garmin inReach, SPOT) and every phone: last position,
errors, when it was added. There you can add trackers for pilots who don't use Glidar themselves, remove them,
and give each one the glider's registration: if the OGN database knows that registration, the tracker's
positions join that glider's OGN track and card; otherwise the tracker is shown under the registration.
Set `admin_key` to protect the page.
