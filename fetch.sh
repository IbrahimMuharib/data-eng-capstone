#!/usr/bin/env bash
# Download the public camera data into data/cameras. Files that are already there are kept.
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p data/cameras/nola; cd data/cameras
CHI=https://data.cityofchicago.org/resource
SF=https://data.sf.gov/resource
ACT=https://www.data.act.gov.au/resource

# get FILE URL [curl args]: write to .part first, so a cut download never looks finished
get() {
  local f=$1 url=$2; shift 2
  if [ -s "$f" ]; then echo "$f: already there"; return; fi
  curl -fsSL --compressed --retry 5 -G "$url" -o "$f.part" "$@"
  mv "$f.part" "$f"; echo "$f: done"
}

pids=()
get chi_speed.csv $CHI/hhkd-xvj4.csv \
  --data-urlencode '$select=camera_id,address,violation_date,violations,latitude,longitude' \
  --data-urlencode '$limit=2000000' & pids+=($!)
# Red light in four pieces, each up to but not including the next start. The last is open-ended.
i=1
for r in "2000-01-01 2017-01-01" "2017-01-01 2020-01-01" "2020-01-01 2023-01-01" "2023-01-01 2100-01-01"; do
  set -- $r
  get chi_red_$i.csv $CHI/spqx-js37.csv \
    --data-urlencode '$select=camera_id,intersection,address,violation_date,violations,latitude,longitude' \
    --data-urlencode "\$where=violation_date >= '$1' and violation_date < '$2'" \
    --data-urlencode '$limit=1000000' & pids+=($!)
  i=$((i+1))
done
get sf.csv $SF/d5uh-bk84.csv \
  --data-urlencode '$select=site_id,location,date,issued_citations,issued_warnings,latitude,longitude,analysis_neighborhood' \
  --data-urlencode '$limit=1000000' & pids+=($!)
# Canberra: TRF_RLC is the fixed cameras. Tickets are split by driver type, so add them up per day.
get act.csv $ACT/vr9h-djj8.csv \
  --data-urlencode '$select=offence_date,camera_location,infringement_type,sum(infringement_count) as violations' \
  --data-urlencode "\$where=infringement_type in('TRF_RLC','TRF_CIN')" \
  --data-urlencode '$group=offence_date,camera_location,infringement_type' \
  --data-urlencode '$order=offence_date,camera_location,infringement_type' \
  --data-urlencode '$limit=500000' & pids+=($!)
get act_places.csv $ACT/426s-vdu4.csv \
  --data-urlencode '$select=camera_type,camera_location_code,location_description,latitude,longitude,decommissioned_camera_date' \
  --data-urlencode '$limit=5000' & pids+=($!)
get chicago_areas.csv $CHI/igwz-8jzy.csv \
  --data-urlencode '$select=area_numbe,community,the_geom' --data-urlencode '$limit=200' & pids+=($!)
for p in "${pids[@]}"; do wait "$p"; done     # any failed download fails the script

# What each city says it holds, to compare with our totals
get src_speed.csv $CHI/hhkd-xvj4.csv --data-urlencode "\$select='speed_cams' as t,count(*) as n,sum(violations) as total"
get src_red.csv $CHI/spqx-js37.csv --data-urlencode "\$select='red_cams' as t,count(*) as n,sum(violations) as total"
get src_sf.csv $SF/d5uh-bk84.csv --data-urlencode "\$select='sf_cams' as t,count(*) as n,sum(issued_citations)+sum(issued_warnings) as total"
get src_act.csv $ACT/vr9h-djj8.csv --data-urlencode "\$select='act_cams' as t,count(distinct offence_date||camera_location) as n,sum(infringement_count) as total" --data-urlencode "\$where=infringement_type='TRF_RLC'"

# The live part: New Orleans tickets for Friday 1 March 2019, and the eight Fridays before.
# Only the time, the camera and the type are downloaded: never the recipient's city or zip code.
cd nola
N=https://data.nola.gov/resource
get day.csv $N/va3u-jspg.csv --data-urlencode '$select=vio_datetime,site_id,vio_type_code' \
  --data-urlencode "\$where=vio_datetime >= '2019-03-01T00:00:00' and vio_datetime < '2019-03-02T00:00:00'" \
  --data-urlencode '$order=vio_datetime,site_id' --data-urlencode '$limit=100000'
get history.csv $N/va3u-jspg.csv --data-urlencode '$select=vio_datetime,site_id,vio_type_code' \
  --data-urlencode "\$where=vio_datetime >= '2019-01-04T00:00:00' and vio_datetime < '2019-02-23T00:00:00' and date_extract_dow(vio_datetime)=5" \
  --data-urlencode '$order=vio_datetime,site_id' --data-urlencode '$limit=200000'
get names.csv $N/va3u-jspg.csv --data-urlencode '$select=site_id,max(location) as location' \
  --data-urlencode "\$where=vio_datetime >= '2019-01-04T00:00:00' and vio_datetime < '2019-03-02T00:00:00'" \
  --data-urlencode '$group=site_id' --data-urlencode '$limit=1000'
get places.json $N/te2d-4txp.json --data-urlencode '$select=camid,camloc,the_geom' --data-urlencode '$limit=1000'
get neighbourhoods.json $N/exvn-jeh2.json --data-urlencode '$select=gnocdc_lab,the_geom' --data-urlencode '$limit=200'
# San Francisco's neighbourhood outlines, for the map
get sf_areas.json https://data.sf.gov/resource/j2bu-swwd.json --data-urlencode '$limit=200'
