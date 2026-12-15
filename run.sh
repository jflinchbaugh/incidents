#!/bin/sh

clojure -J-server -J--enable-native-access=ALL-UNNAMED -J-Xms1g -J-Xmx1g \
        -M -m incidents.core "$@"
