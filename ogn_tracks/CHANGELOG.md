## 0.9.75
- Thermal statistics: two aircraft under one ID (seen: one in Namibia, one in Europe) no longer draw lines across the heatmap between them; each keeps its own flight. A transmitter that sends broken positions, which drew wide bands, is left out. The stored days are worked out once more in the background after the update (about 20 minutes).

## 0.9.74
- The thermal heatmap is added up here, once for every new day, and Glidar only fetches the finished map (`/api/heat`). For Namibia that is about 70 KB instead of 3.6 MB (30 MB unpacked). It also makes a heatmap for the Alps possible. The maps are in `heat` in the add-on's data (a few MB, left out of backups; they are made again if they are missing).
- Thermal statistics count real gliders only. Planes, helicopters and jets that came in as "glider" (heard by transponder, or with a wrong ID in the OGN device database) made whole regions look poor in thermals, most of all in Europe. After the update the days whose positions are still stored are worked out again in the background, one at a time.
- Working out the statistics of a day no longer keeps the database locked meanwhile.

## 0.9.73
- The hi-res photo background now also comes from this server, because EOX's free server lets part of the requests hang for 2 to 20 seconds. The photo tiles of the areas in `regions` are kept on disk: fetched slowly ahead (about 1 GB, a day and a half), the rest as soon as somebody looks at it. Glidar uses them on its test site first and still asks EOX itself when this server doesn't have a tile.
- New options `photo` (on) and `photo_max_mb` (4000). Nothing is stored when less than 3 GB of the disk is free, and the tiles stay out of Home Assistant backups. `/api/status` shows how many there are under `photo`.

## 0.9.72
- Uses your own ADS-B receiver. The Aviation Feeder add-on on the same Home Assistant is found by itself; another receiver (readsb / tar1090) can be given in the new option `receiver_url`. Gliders it hears are recorded, without using up requests to adsb.lol.
- Jets, motor planes and helicopters it hears are passed on to Glidar for "Other aircraft", with flight number, type and the last hour of their track (`/api/aircraft`). They are kept in memory only. Glidar shows them on its test site first.
- Where the receiver stands is never passed on. `/api/status` shows `receiver_ok`, `receiver_aircraft` and `receiver_error`.

## 0.9.71
- ADS-B: a jet or light plane no longer shows up as a glider. Some gliders are in the OGN device database under an ID that is really the transponder address of another aircraft (seen: D-5241, an ASW 24, under the address of a Citation jet, and OK-7430, an Astir, under that of an Airbus A320). Such an aircraft is now recognised by its category, speed or registration and left out.
- Points of such an aircraft that were already recorded are left out of the glider's track, barogram and distance, so they no longer hide the glider's own FLARM track.

## 0.9.70
- Cloud base in the Andes near Santiago: a finer forecast (88 points about 25 to 45 km apart, from the ICON model through Open-Meteo, every 6 hours) instead of points 150 km apart, the nearest of which lies in the valley. Over the high mountains the base was 1 to 2 km too low. Shown on Glidar's test site first.

## 0.9.69
- ADS-B: the server counts its own requests to adsb.lol and stops at 90% of the hourly and 95% of the daily limit, because adsb.lol can revoke a key that keeps hitting its limits (300 an hour and 1,000 a day with a free key). The count survives a restart.

## 0.9.68
- ADS-B works again: adsb.lol now answers only 500 requests a day per internet address, and this add-on asked thousands of times, so it was refused nearly always. It now asks only for areas somebody has open in Glidar: every minute while there are ADS-B gliders, else every 10 minutes. When the day's requests are used up it waits as long as adsb.lol says, for all areas together.
- New option `adsb_key` for an adsb.lol API key, which allows more requests a day. With a feeder key (7,200 a day) areas nobody is looking at are recorded too.
- `/api/status` shows `adsb_limit`, `adsb_left` (requests left today), `adsb_paused_until` and `adsb_refusal` (what adsb.lol said when it last refused).

## 0.9.67
- Admin page: each satellite tracker has a Pilot field. Fill it in when someone else flies with the tracker than the name on its Garmin or SPOT page; left empty, that page's name is shown as before.
- Admin page: "Hide the name on Glidar" shows a tracker without any pilot name.

## 0.9.66
- Clouds and satellite picture for the Americas, from GOES-East (NOAA) through NASA GIBS, every 10 minutes and about 40 minutes behind. Add the area to `regions` and `sat_regions` as usual, for example `-33.38,-70.58,450` for Vitacura (Santiago, Chile). Areas west of 37.5° W use GOES-East by themselves. No lightning there yet.
- There, snow on the mountains and salt flats are no longer taken for cloud: the picture is compared with what the place looked like at the same hour on the last 8 days.
- Himawari areas at night: the coldest cloud tops no longer show as holes in the clouds.
- /api/status also shows which GOES-East picture the server last saw.

## 0.9.65
- Netto map: the 60 seconds before and after circling (30 seconds around other turns) no longer count. A glider is already or still in the thermal then, and that showed up as patches of rising air at nearly every thermal.

## 0.9.64
- Netto map: only straight flight counts; circling and turning are left out (circling used to count for 30 %).
- Netto map: each glider's own sink now comes from the polar of its type (from XCSoar's table), with water ballast on strong days and corrected for the thinner air up high. An unknown type counts as an Arcus on strong days. Before, there were only three rough polars, which made the air look about 0.7 m/s too good.

## 0.9.63
- The server reports its real version again (it had said 0.9.57 since that release).

## 0.9.62
- /api/status also gives retention_days, for the privacy note on the site.

## 0.9.61
- Cloud base forecast from Open-Meteo (5 x 5 points about 150 km apart, every 3 hours): the observed cloud base is capped at the forecast + 400 m (so wave climbs don't lift the clouds), and the forecast is used where nobody climbed.
- The cloud base drops within about 20-30 minutes when at least 3 climbs from 2 gliders stop while still climbing well, lower down.

## 0.9.60
- /api/cloudbase also gives regional cells (about 75 km): how much higher or lower the cloud base is in each, from the climbs made there, so the 3D clouds can follow it.

## 0.9.59
- Live thermals: a glider's launch is no longer marked as a thermal. Climbs only count once the glider has been more than 1000 m above the ground or more than 6 km from where it took off (self-launchers circling up under engine near their field were showing as thermals).

## 0.9.58
- New `/api/cloudbase`: cloud base through the day near a site (every 10 min, from the tops of good climbs, corrected by later climbs and smoothed), so the 3D clouds in Glidar keep a steady base in replay.

## 0.9.57

- Counts SeeYou Navigator positions from OGN (in your regions) and lists the devices in /api/status under "navigator", to see who flies with it (nav_lines counts every Navigator packet received)

## 0.9.56

- ADS-B: a single failed poll is no longer written to the log; only three or more in a row, plus a note when it works again

## 0.9.55

- OGN connection watchdog: when the APRS connection stays open but brings no positions for 10 minutes, the server reconnects instead of waiting (gliders could otherwise turn "lost" until a restart).

## 0.9.54

- Netto map: also sent per hexagon of about 3 km (netto, number of gliders and measurements, age of the newest), for Glidar's hexagon look.

## 0.9.53

- Trackers page: phone messages that reach the server but cannot be used (wrong key, no identifier, no position, wrong address) are listed with the reason, so a phone that does not show up can be diagnosed.

## 0.9.52

- Free distance list (/api/flown) also gives each glider's name (competition id or registration) where the owner allows it in the OGN database, and leaves out tow planes and other non-gliders. Used for the day summary in Glidar's traffic list.

## 0.9.51

- Wind: Open-Meteo is asked once every 3 hours per area instead of every hour (each answer holds yesterday to tomorrow, hour by hour). Hourly calls for several areas ran past Open-Meteo's daily limit, so New Zealand got no wind. When Open-Meteo refuses, the last data it gave keeps being used.


## 0.9.50

- ADS-B: aircraft that OGN's device database lists as something other than a glider (plane, ultralight, helicopter, drone) are no longer picked up, even when their transponder sends the glider category. An ultralight tow plane in New Zealand showed up as a glider.

## 0.9.49

- Himawari (New Zealand clouds): the list of NASA GIBS pictures is fetched past any cache, and the newest time is also read from the end of the listed range, so the server no longer sits on a picture half an hour older than GIBS has.
- /api/status shows which Meteosat and Himawari pictures the server last saw, and any error getting the list.

## 0.9.48

- Satellite pictures (and their cut tiles) of 12 December 2026 are kept until the end of December instead of two days: a good test day. Tracks are kept for retention_days as before (30 by default).

## 0.9.47

- Himawari areas: pictures saved by older versions (which tried Meteosat there and got nothing) are made again from Himawari, and their cut tiles thrown away.

## 0.9.46

- Clouds for areas Meteosat cannot see (East Asia, Australia, New Zealand): from Himawari-9 (Japan Meteorological Agency) through NASA GIBS, every 10 minutes, about 40 minutes behind. Add the area to sat_regions as usual (e.g. -44.48,169.97,450 for Omarama); areas east of 75° E or west of 150° W use Himawari by themselves. By day from the red visible channel (grey, no colour: clouds from brightness, so snow on the mountains can look like cloud), at night from the infrared. No lightning there.
- The position correction (parallax) works from the satellite actually used (Himawari stands above 140.7° E).

## 0.9.45

- A backup server now records the same regions as the main server: it takes them with the trackers at every sync (every 2 minutes) and reconnects to OGN with the new filter when they change. Its own regions setting is only used until the first sync.

## 0.9.44

- Cloud tiles of archived pictures are kept on disk next to the picture (a .t folder) once cut: replaying a day a second time, or by someone else, needs neither the picture nor any cutting (0 ms instead of 0.5-2.5 s a tile). The folder goes with the picture after two days, or when the picture is made again.
- Web map tiles from zoom 7 on are cut without moving the rows to Mercator (under a pixel of difference there): about half the work.

## 0.9.43

- Cloud and satellite tiles also as standard web map tiles (/api/sat/tile?s=merc&z&x&y, zoom 0-13), for the WebGL version of Glidar (MapLibre).

## 0.9.42

- Transmitters that send broken positions are left out of tracks, flown distances and the netto map. Seen today: one ID (4B5171, not in the glider database) whose longitude jumped between 15° and 19° E every few seconds, which drew long east-west lines across the map and gave '2974 km' free distance.

## 0.9.41

- Cloud shadows fade out as the sun gets low (from 12° down to 3°). Before, evening pictures had long, very dark shadows that looked patchy and jumped to none at all when the night picture took over.

## 0.9.40

- Netto map (/api/netto?near=lat,lon&t=): how much the air went up or down along the gliders' paths in the last hour, from the stored tracks. Vertical speed plus the glider's own sink (a polar by glider type, total energy so pull-ups don't count as lift), wind from how circling gliders drift. Low points (circuits, aerotows) and the first minutes after take-off are left out. A new map every 2 minutes, also for past moments. Ground heights come from Mapterhorn and are kept in /data/dem.

## 0.9.39

- A new satellite picture is announced to pages only once it is ready: until then pages keep the previous one, and the new one is made in the background. Before, every page waited 20-40 s for it with an old or empty cloud layer.

## 0.9.38

- Cloud tiles tell how long they took (Server-Timing: making or reading the picture, cutting the tile), for Glidar's debug overlay (?debug=1).

## 0.9.37

- The free distance on the glider card (worked out on the server) now ignores points from another continent under the same ID and points the glider could not have reached (over 350 km/h). Two Namibian gliders showed 51,000 km.

## 0.9.36

- Cloud shadows a little lighter, most of all with a low sun: 62 % around midday, 44 % late in the day (were 70 % and 56 %).

## 0.9.35

- Cloud tiles stay crisp when zoomed in far (enlarged as far as needed, up to tile level 9).

## 0.9.34

- Cloud tiles are made with a margin and then cut, so neighbouring tiles join without visible edges.

## 0.9.33

- Cloud and satellite pictures also as tiles (/api/sat/tile): a fixed grid of 512-pixel squares, so the map can fetch them side by side and in parallel, and browsers and Cloudflare can keep them. Zoomed in, tiles get the same smooth enlargement as before.

## 0.9.32

- Zoomed-in clouds even crisper (less smoothing, harder cloud edges), without a light rim around them.
- Small clouds (one or two satellite pixels) now cast a visible shadow too.

## 0.9.31

- Zoomed-in clouds crisper: less smoothing and much sharper cloud edges, so cumulus get clear round outlines instead of a soft blur.

## 0.9.30

- Clouds no longer look blocky when zoomed in: the part you look at is enlarged smoothly (up to 4×) and the cloud edges are made crisp again, giving round soft outlines instead of 1 km steps. Shadows keep soft edges.
- Darker cloud shadows: 70 % around midday, 56 % with a low sun.
- The stored cloud pictures now live in Home Assistant's media folder, media/glidar/sat (next to the heatmaps), so you can look at them in the Media browser or over Samba. Pictures from earlier versions move over by themselves after the update.

## 0.9.29

- Trackers page: a phone's last contact also says how old the position it sent was, marked "catching up" when it is more than 2 minutes behind (Traccar Client sending its offline buffer). The two new reasons for left-out phone positions are translated.

## 0.9.28

- Darker cloud shadows: 60 % around midday, 48 % with a low sun (were 45 % and 36 %).

## 0.9.27

- Cloud shadows show better around midday: the real shadow (about 1 km away when the sun is high) hid under its own cumulus. It is now drawn at least 1.5 km away and up to twice as far (at most 3 km), and a little darker; long morning and evening shadows keep their real length and darkness. Applies to newly made pictures.

## 0.9.26

- Live positions for blocked networks (recent?ogn=1) only use an aircraft's points inside the asked area, so a second aircraft with the same ID on another continent can't move the glider there.

## 0.9.25

- Two aircraft with the same FLARM ID, one in Namibia and one in Europe, made one track jumping between continents. Tracks now keep only the points near the place asked about (the page sends its site), else near the region with most points.

## 0.9.24

- Traccar: when the phone loses GPS, Traccar Client keeps sending its last fix with a new time. Those repeats, and any phone position the glider could not have reached from its previous point (over 400 km/h), are now left out. Such positions already stored in the last 3 days are removed once at start.

## 0.9.23

- Every stored position now says where it came from: OGN, the glider's ADS-B transponder, Traccar (the pilot's phone) or inReach/SPOT. The glider card on glidar.org colours the stretches that did not come from OGN. Positions stored before this update count as OGN.

## 0.9.22

- Clouds stay fresh when EUMETSAT's true colour picture runs late (it sometimes stalls for an hour or more while the single channels keep coming): the server then makes the colour itself, from the fresh visible channel with the ground colour of the last true colour picture. Those pictures are made again once EUMETSAT's colour arrives.

## 0.9.21

- A phone joined to a glider now only fills the gaps in OGN: positions from moments when OGN heard the glider are left out (the phone can be on the ground at the field while the glider flies). Stray phone positions already mixed into a glider's track (spikes back to the field) are removed once at start.

## 0.9.20

- A glider's ADS-B transponder (or a phone whose identifier is not the registration) that keeps flying right next to an OGN glider for 5 minutes, with no other glider that close, now joins that glider's track instead of showing up as a second, unnamed aircraft. Earlier positions move along.

## 0.9.19

- Clouds on map at night now also work on cold winter nights (Benelux): the clouds are taken from the GeoColour picture as well, as the infrared thresholds were set for warm Namibian ground and saw nothing.

## 0.9.18

- Backup self-update: if Home Assistant refuses to let the add-on update itself, it now switches on Home Assistant's own "Auto update" for the add-on instead (which then installs new versions on its own), and the status shows what happened instead of staying at "updating".

## 0.9.17

- Reports its version correctly again (0.9.16 still said 0.9.15), so the backup server sees the newer version and updates itself.

## 0.9.16

- Clouds on map: clouds are moved back to where they really are (Meteosat sees them at an angle, so they appeared a few km too far from the equator), and their shadows fall from an estimated cloud height, so they lie beside the clouds in the morning and late afternoon.

## 0.9.15
- Backup server updates itself: when the main server runs a newer Glidar (seen in the 2-minute sync), the backup reloads the add-on store and updates its own add-on (option `auto_update`, on by default; at most one try per 30 minutes). On demand: `https://<backup>/api/selfupdate?key=<admin key>`. The add-on now asks for Supervisor access (manager role) to be able to do this; Home Assistant shows that as a lower security rating.

## 0.9.14
- /api/flown also gives each glider's time in the air today ("dur", seconds), so Glidar can show the average speed (free distance over flying time).

## 0.9.13
- /api/sat/info also lists how many satellite pictures are stored per day (UTC date) for that area.

## 0.9.12
- Satellite pictures for replay: the main server now prepares every daylight picture (sun above -6°) of yesterday and today for each area, whether anyone is watching or not, and keeps them on disk in the add-on's data folder (sat/, about 0.5 to 1 GB; older ones are deleted). Missing pictures of today and yesterday are fetched one at a time, newest first, with a pause between them and a long wait after errors, so EUMETSAT is not hammered. Replay of today and yesterday then shows clouds at once. A backup server keeps nothing on disk.

## 0.9.11
- Free distance uses less CPU: the list is refreshed every 5 minutes (was 2) and each glider's distance is worked out again at most every 10 minutes.

## 0.9.10
- Distance in the traffic list is now the WeGlide-style free distance (start, up to 5 turnpoints, finish; finish at most 1000 m below the start), the same number as on Glidar's glider card. Worked out only for tracks with new points.

## 0.9.9
- Distance flown counts the track in steps of at least 3 km, so circling in thermals no longer inflates it (it came out about twice the real cross-country distance).

## 0.9.8
- New /api/flown?since=<ms>: distance flown per aircraft since that time (km, airborne parts of the track only), for the traffic list. Cached for 2 minutes.

## 0.9.7
- Satellite clouds at night: EUMETSAT's true-colour image is plain white after dark, so the server now uses the GeoColour picture (infrared clouds over the night ground) for "Live satellite" and the 10.5 µm infrared channel for "Clouds on map".

## 0.9.6
- On a backup server (`primary_url` set) the satellite clouds stay light: at most 4 images in memory and no 4-hour history, so it stays under about 1 GB of RAM (fine for a Raspberry Pi). The main server is unchanged.

## 0.9.5
- Renamed to Glidar, with the Glidar logo. Same add-on: settings and data stay.
- Satellite clouds: while an area is in use the server also prepares its images of the last 4 hours (one per minute in the background), so replay shows clouds at once. Keeps up to 60 images in memory (about 1.5 GB for Namibia and Benelux together).

## 0.9.4
- Satellite clouds prepared on the server (options `sat`, `sat_regions`). Every 10 minutes, for areas someone looked at in the last 90 minutes, the server fetches the Meteosat 1 km true-colour and 500 m visible images once, sharpens the colour with the 500 m channel and makes two pictures: clouds only (shaded, with ground shadows) and the whole picture. Glidar gets just the part it shows: faster, less work for phones, and the server retries when EUMETSAT is busy. Replay times are made on request. Needs a rebuild (adds numpy and Pillow), so the update takes a little longer.
- New /api/sat and /api/sat/info.

## 0.9.3
- /api/recent?ogn=1 (optionally &bbox=s,w,n,e) also returns live OGN aircraft (last few minutes), so Glidar keeps showing traffic when a network blocks live.glidernet.org.

## 0.9.2
- Wind: /api/wind takes `t=` (a time in ms) for replay. One Open-Meteo call per area per hour now fetches yesterday to tomorrow, so earlier hours cost nothing extra.

## 0.9.1
- Live thermals: climbs that start within 250 m of the aircraft's ground level (its lowest altitude in the last 12 hours) are launches, not thermals, and are left out.

## 0.9.0
- Backup server. Run this add-on on a second Home Assistant (another network) as a backup for live tracks:
  - On the backup set `primary_url` (address of the main server) and the same `admin_key` as the main server. It records OGN and ADS-B itself, copies trackers and phones (with their recent positions) from the main server every 2 minutes and polls the satellite trackers itself. It makes no statistics.
  - On the main server set `backup_url` (public address of the backup). Glidar learns it from the main server and switches to the backup by itself when the main server doesn't answer.
- New /api/sync (admin key) used by the backup.

## 0.8.9
- The statistics behind the heatmap keep their 6 m/s limit (very strong climbs are one-offs, e.g. under a developing Cb).

## 0.8.8
- Live thermals: climbs up to 15 m/s average are kept (Namibian thermals can reach 9 m/s).

## 0.8.7
- New /api/thermals: thermals that gliders circled in during the last 90 minutes (or up to a replay time with ?t=), grouped per thermal with climb rate, base and top height, number of gliders, wind drift and whether someone is circling in it now. Used by Glidar's live thermals layer.

## 0.8.6
- Admin page: phones now show up as soon as they contact the server, even when none of their positions could be kept, with the last contact time and why positions were dropped (not GPS accuracy, phone clock off, outside the recorded areas). The first contact of each phone is also written to the log.

## 0.1.0
- First version: OGN APRS recorder, SQLite storage, track API with CORS, gzip, optional HTTPS, IGC export.


## 0.1.1
- Add build.yaml (base image) so newer Home Assistant versions can build the add-on

## 0.2.0
- Optional Convek soaring forecast: set `convek_key` (free key from convek.dev). The add-on fetches thermal strength, cloudbase and convergence a few times a day (18 requests/day by default, within the free 25) and serves them at `/api/convek` for Glidar.

## 0.2.1
- Convek: smaller default area inside the model edge (5.25–7.0 E, 50.2–52.6 N), show Convek's error message, and stop after the first rejected request so the daily quota is not used up.

## 0.2.2
- Convek sandbox keys: use the archived test day the sandbox offers, and mark the data as sandbox so Glidar labels it as test data.

## 0.3.0
- Garmin inReach: MapShare links (from the Glidar settings or the `mapshare` option) are polled every 2 min and stored like OGN points, so gliders stay visible outside OGN coverage.
- New endpoints: `POST /api/mapshare`, `GET /api/mapshare`, `GET /api/recent`.

## 0.4.0
- Thermal statistics from OGN: each night every finished day of glider tracks is turned into climbs and visited 1 km cells (anonymous, gliders with "no tracking" in the OGN database left out). Glidar adds them to the all-day heatmap.
- New endpoint: `GET /api/stats`.

## 0.5.0
- Home Assistant sensors: gliders in the air now, gliders seen today, OGN flights and thermals of the last full day, totals, number of heatmap snapshots.
- OGN visits now record the local half hour, so OGN flights also count in the time-of-day heatmaps (older days stay all-day only).
- Daily heatmap snapshots (IGC + OGN, ground-source and climb views) as PNG in /media/glidar, visible in the Media browser.

## 0.5.1
- Default regions now cover northern France, Benelux, all of the Netherlands, Germany and Poland (existing installs keep their own regions: edit them in the add-on options).

## 0.5.2
- The log now says when Home Assistant sensors start publishing, or why they cannot.
- No more "Broken pipe" tracebacks when a phone closes the page before an answer arrives.

## 0.5.3
- Fix: Home Assistant sensors now find the Supervisor token (it was hidden from the server by the container's startup system).

## 0.5.4
- Fix: after a day or so the add-on could run out of open files ("unable to open database file", "No file descriptors available") and stop answering, so Glidar said it couldn't reach the track server. The web API and background jobs now share a small pool of database connections instead of opening one per request, stalled connections are dropped after 30 s, the APRS socket is closed on every reconnect, and the open-file limit is raised.
- Safety net: if open files still pile up, the server restarts itself in place. `/api/status` now shows `fds`, `rss_mb` (open files, memory) for diagnosis.

## 0.5.5
- Faster replay: a request for one area (`bbox`) now only reads the aircraft that were inside that area. Before, it read every aircraft of the day from all regions first, which took up to a minute late in the day and could leave out local gliders once more than 300 aircraft had been recorded.

## 0.6.0
- New: ADS-B. Gliders whose transponder sends ADS-B (or that receivers can place by multilateration) are taken from the free adsb.lol network every 20 s and stored like OGN points, under their ICAO address. Many gliders use that address as their FLARM ID too, so the points fill gaps in the same track. Only gliders are kept: ADS-B category "glider", or an address the OGN device database lists as a glider. Owners who chose "no tracking" in the OGN database are skipped. Glidar shows an ADS-B position live only where OGN has nothing recent.
- Coverage depends on adsb.lol receivers: good in Europe, none in Namibia at the moment.
- Options `adsb` (on/off) and `adsb_poll_s`. `/api/status` shows `adsb_polls`, `adsb_points`, `adsb_gliders_now`, `adsb_error`.

## 0.6.1
- Less CPU: every Glidar page load asks for the thermal statistics, and each time the server rebuilt several MB of JSON from the database (about 3 seconds of work on a Raspberry Pi-class machine). The finished answer is now kept and reused until the next day's statistics are added.
- The Home Assistant sensors for gliders now and today no longer scan all of today's points every 5 minutes.

## 0.7.0
- Pilots' phones as trackers: positions from the free Traccar Client app (classic and new formats) at `/api/phone`, joined to the glider's OGN track by registration or FLARM ID; positions stored while offline arrive later and fill the gap. Setup page for pilots at `/phone`. New options `phone` and `phone_key`.
- SPOT trackers: add a SPOT XML feed ID wherever a MapShare link goes; its positions are read every 2.5 min and shown like inReach.

## 0.7.1
- ADS-B: no more "429 Too Many Requests" storms. Areas are asked one by one with a pause in between, only in daytime there, and an area that adsb.lol asks to slow down is paused (respecting its Retry-After). The log notes this at most once an hour. Default interval now 30 s.

## 0.8.0
- Tracker page at `/admin`: every inReach/SPOT tracker and phone with its last position and errors; add and remove trackers, and link each to a glider registration so its positions join that glider's OGN track. Optional `admin_key`.
- 0.8.1: with `admin_key` set, removing a tracker needs the key, except from the browser that added it (it gets a token for that).

## 0.8.2
- `/api/origins`: which airfield each glider took off from today (nearest given field to its first positions, within 4 km), so Glidar can colour gliders by home field.

## 0.8.3
- Tracker page in English, Dutch, German and French (language buttons; follows Glidar's language when opened from its menu).

## 0.8.4
- `/api/wind`: forecast wind (ground, 850, 700, 600 hPa) for the current hour on a 0.75° grid over an area, fetched from Open-Meteo once per area per hour and shared by all Glidar users.

## 0.8.5
- Tracker page: sign-in form for the admin key with "Remember on this device" (or only for this browser session), works with the browser's password manager; "Forget the saved key" link.
