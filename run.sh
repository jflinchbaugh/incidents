#!/bin/sh

clojure -J-server -J--enable-native-access=ALL-UNNAMED -J-Xms256m -J-Xmx256m \
        -M -m incidents.core "$@"
