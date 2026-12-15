#!/bin/sh

# we give 3G of memory to run clerk with the years of data
clojure -J-server -J--enable-native-access=ALL-UNNAMED -J-Xms3g -J-Xmx3g \
        -M -m incidents.core "$@"
