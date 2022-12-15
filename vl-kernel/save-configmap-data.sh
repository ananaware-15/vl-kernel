#!/bin/sh

UUID="$1"

kubectl -n $KUBE_NAMESPACE get configmaps "${UUID}"-conf -o json | jq '.data' > "${UUID}"-conf.json
