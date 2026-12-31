# Exploratory checks after fitting the initial models

The initial additive index model extrapolated poorly to the single-turn replay.
These are diagnostics motivated by that result. They do not constitute an
independent confirmation of a rule selected on the same samples.

* Compress only staged session ID, turn, timestamp, token count and message
  number lists in sorted key order. Use 8,192-row groups, 1 MiB chunks, level
  3 with LDM and 128 MiB window. Estimate overhead as the median residual in
  total bytes on the other coding samples. Keep the uncalibrated predictions.
* Test whether identical identifier frequencies and message lengths imply the
  same cost by shuffling each list with a fixed seed. This diagnostic changes
  message order and is not a storage candidate.
* Inspect index extrapolation on the four archived replays using coding
  samples only for calibration. No sampling is conducted.
* Also test the same two reuse predictors used for repeat bytes on index
  costs, including a base cost given that references remain without repetition.
  Compare them with adding an edit-rate term (fraction of requests that omit
  the immediately preceding ordered history as a prefix), both as a model of
  index bytes and as a sensitivity check for the repeat term. Do not choose
  a winner from these checks for the primary statistic.
