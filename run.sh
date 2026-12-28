#!/bin/sh

clojure -J-server -J--enable-native-access=ALL-UNNAMED \
        -J--sun-misc-unsafe-memory-access=allow \
        -J-Xmx2g \
        -M -m incidents.core "$@"
