#!/bin/sh

clojure -J-server -J--enable-native-access=ALL-UNNAMED -J-Xms2g -J-Xmx2g \
        -M -m incidents.core "$@"
