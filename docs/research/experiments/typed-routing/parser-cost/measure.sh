#!/usr/bin/env bash
cd "$(dirname "$0")"
for n in base s3p sqlp syql; do
  uptime
  rm -rf /home/tk/build-scratch/target-hdb-857/par-$n
  export CARGO_TARGET_DIR=/home/tk/build-scratch/target-hdb-857/par-$n CARGO_BUILD_JOBS=2
  bash ~/build-scratch/bin/cargo-slot.sh bash -c "cd $n && s=\$(date +%s.%N); cargo build --release -q 2>&1 | tail -20; e=\$(date +%s.%N); echo TIME $n \$(echo \"\$e - \$s\" | bc)"
  b=$CARGO_TARGET_DIR/release/$n; cp $b /home/tk/build-scratch/tmp/t857/$n.bin; strip /home/tk/build-scratch/tmp/t857/$n.bin
  echo SIZE $n $(stat -c %s $b) stripped $(stat -c %s /home/tk/build-scratch/tmp/t857/$n.bin)
done
