#!/bin/sh
# Skaffold's build step for the dev loop (skaffold.yaml). Skaffold sets $IMAGE to the
# tag it wants. Kiri's k3s has no registry and its own containerd, so the image is built
# with Docker and imported straight into k3s. From the repository root; the argument picks
# the Dockerfile (flink/Dockerfile for the job).
set -eu
export PATH="$PATH:$HOME/.kiri/bin"
docker build -t "$IMAGE" -f "${1:-Dockerfile}" .
# For an image it doesn't push, Skaffold deploys <name>:<image ID> (so the pods run
# exactly this build), so k3s needs that tag as well.
id_tag="${IMAGE%:*}:$(docker image inspect -f '{{.Id}}' "$IMAGE" | cut -d: -f2)"
docker tag "$IMAGE" "$id_tag"
docker save "$IMAGE" "$id_tag" | docker exec -i kiri-k8s ctr -n k8s.io images import -
