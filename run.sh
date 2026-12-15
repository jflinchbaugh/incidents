#!/bin/sh

clojure -J-server -J--enable-native-access=ALL-UNNAMED -J-Xms3g -J-Xmx3g \
        -M -m incidents.core "$@"
