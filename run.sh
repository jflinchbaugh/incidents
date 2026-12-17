#!/bin/sh

clojure -J-server -J--enable-native-access=ALL-UNNAMED -J-Xmx1024m \
        -M -m incidents.core "$@"
