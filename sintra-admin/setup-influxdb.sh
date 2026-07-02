#!/bin/bash
# SINTRA Admin — InfluxDB setup
# Creates the sintra_admin bucket and a token scoped to it, then prints the
# token so you can paste it into .env.
#
# Run once on the SINTRA server. Idempotent: if the bucket already exists,
# it is reused.
#
# Requires: influx CLI configured with an admin token (the same one the
# pipeline uses). If `influx bucket list` works, you're set.

set -euo pipefail

ORG="sintra"
BUCKET="sintra_admin"
RETENTION="90d"

echo "→ SINTRA Admin InfluxDB setup"
echo "  Org:       $ORG"
echo "  Bucket:    $BUCKET"
echo "  Retention: $RETENTION"
echo ""

# 1. Verify influx CLI is reachable
if ! command -v influx &>/dev/null; then
    # Try the local binary if it's not on PATH
    if [ -x "/root/influx" ]; then
        INFLUX="/root/influx"
    else
        echo "ERROR: influx CLI not found. Install it or adjust PATH."
        exit 1
    fi
else
    INFLUX="influx"
fi

# 2. Check we can talk to InfluxDB
if ! $INFLUX bucket list --org "$ORG" >/dev/null 2>&1; then
    echo "ERROR: Cannot list buckets. Is the influx CLI configured with an"
    echo "       admin token? Try: influx config list"
    exit 1
fi

# 3. Create the bucket if it doesn't exist
if $INFLUX bucket list --org "$ORG" --name "$BUCKET" >/dev/null 2>&1; then
    echo "✓ Bucket '$BUCKET' already exists — reusing"
else
    echo "→ Creating bucket '$BUCKET'"
    $INFLUX bucket create --org "$ORG" --name "$BUCKET" --retention "$RETENTION"
    echo "✓ Bucket created"
fi

# 4. Get the bucket ID
BUCKET_ID=$($INFLUX bucket list --org "$ORG" --name "$BUCKET" --hide-headers | awk '{print $1}')
echo "  Bucket ID: $BUCKET_ID"

# 5. Create a read+write token scoped to this bucket only
echo ""
echo "→ Creating read+write token scoped to '$BUCKET'"
echo "  (read is needed for the audit-log panel; write for recording changes)"
echo ""

TOKEN_OUTPUT=$($INFLUX auth create \
    --org "$ORG" \
    --read-bucket "$BUCKET_ID" \
    --write-bucket "$BUCKET_ID" \
    --description "sintra-admin module token" \
    --hide-headers)

# The influx CLI separates columns with TABS. The description contains spaces,
# so we MUST split on tab, not whitespace, or the token column shifts.
# Columns: ID <tab> Description <tab> Token <tab> User <tab> ...
TOKEN=$(echo "$TOKEN_OUTPUT" | awk -F'\t' '{print $3}')

echo "════════════════════════════════════════════════════════════════"
echo " TOKEN CREATED — add this to /root/sintra-admin/.env"
echo "════════════════════════════════════════════════════════════════"
echo ""
echo "INFLUX_ADMIN_TOKEN=$TOKEN"
echo ""
echo "════════════════════════════════════════════════════════════════"
echo ""
echo "Next steps:"
echo "  1. Edit /root/sintra-admin/.env"
echo "  2. Set the INFLUX_ADMIN_TOKEN line to the value above"
echo "  3. systemctl restart sintra-admin"
echo "  4. Verify: curl http://127.0.0.1:8765/health/full -H 'X-WEBAUTH-USER: pradeep'"
echo "     (should no longer warn about the token)"
