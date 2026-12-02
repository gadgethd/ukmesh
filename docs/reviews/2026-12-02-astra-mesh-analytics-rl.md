# UKMesh analytics collection rate limit (#782)

Both exact `/_stats/api/send` locations now use the existing `$mesh_client_ip` mapping. Each nginx instance allocates a 10 MB zone, allows 60 requests per minute per client with a burst of 30 served immediately, and returns HTTP 429 for excess requests. The tracker script and proxy headers retain their original configuration.

## Verification

PROOF: `python3 scripts/check-analytics-rate-limit.py -> OK`

The standalone check exited 1 on base `63dd5645e`, identifying the missing zone, limit and status in each file. It exited 0 on the patched files. Ten in-memory negative controls covered a duplicate zone, a server-scoped zone, a commented-out collection limit, a limit on the script, and an incorrect status in each frontend. All ten were rejected. Verification was static. The worktree has no nginx binary or existing nginx lint job.

Run `git diff --stat 63dd5645e HEAD` for the complete change and `git diff 63dd5645e HEAD -- nginx.app.conf nginx.website.conf` for the directives.

## LIVE-APPLY (human operator)

From the live Compose project at the approved release revision, with its existing production `.env`, run the following in Bash. Compose supplies the build arguments for `Dockerfile.website` and `Dockerfile.app`. The website helper verifies the served bundle and updates the website image pin. Review any reported drift before approving an intentional website release with the helper's `--force` flag.

```bash
set -e
revision=$(git rev-parse HEAD)
website_image="meshcore-analytics-website:$revision"
app_image="meshcore-analytics-app:$revision"
compose=(docker compose -f docker-compose.yml -f docker-compose.live.yml)
SOURCE_REVISION="$revision" WEBSITE_IMAGE="$website_image" "${compose[@]}" build website-ukmesh
SOURCE_REVISION="$revision" APP_IMAGE="$app_image" "${compose[@]}" build app-ukmesh
bash scripts/deploy-website.sh "$website_image" website-ukmesh
app_digest=$(docker image inspect --format '{{.Id}}' "$app_image")
grep -q '^APP_IMAGE=' .env
sed -i "s|^APP_IMAGE=.*|APP_IMAGE=$app_digest|" .env
APP_IMAGE="$app_digest" "${compose[@]}" up -d --no-build --no-deps --wait app-ukmesh
"${compose[@]}" exec -T website-ukmesh nginx -t
"${compose[@]}" exec -T app-ukmesh nginx -t
```
