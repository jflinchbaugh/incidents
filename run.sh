#!/bin/sh

clojure -J-server -J--enable-native-access=ALL-UNNAMED -J-Xms512m -J-Xmx512m \
        -M -m incidents.core "$@"
