# Start the FIPS node, serve the file over it, and die at once when told to.
set -eu

rm -f /etc/fips/fips.pub "/signals/$LABEL".*
fips --config /etc/fips/fips.yaml &
until [ -s /etc/fips/fips.pub ] && [ -e /sys/class/net/fips0 ]; do sleep 0.2; done

# 300 kB/s, so that there is time to stop a source by hand mid-transfer
python3 "/srv/${SCRIPT:-swarm.py}" serve --file /srv/content --port 8000 --rate 300000 &
cp /etc/fips/fips.pub "/signals/$LABEL.pub"

until [ -e "/signals/$LABEL.kill" ]; do sleep 0.1; done
kill -9 -1  # every process here, including FIPS: the node vanishes without a goodbye
