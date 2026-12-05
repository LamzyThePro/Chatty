# Spark Monitor

Live health, graphs, error codes and server controls for the Spark messaging app.

## Usage

Needs Wi-Fi set up in Settings first. Left and Right switch pages:

* **Overview** shows an all-good banner plus users, sessions, messages, Spark AI, errors and Arcade numbers, and a 24 hour health strip (one block per hour: green = fine, amber = app errors, red = server errors). Select refreshes.
* **Graphs** show messages, errors, Spark AI use, new users and server latency. Up and Down pick the graph.
* **Stats** shows the busiest hour, the average per hour and a 3 hour trend, error counts and a breakdown of recent errors, Spark AI use against the daily limit, and connection details (database speed, outages, time online).
* **Errors** lists error codes the moment they happen. A red bar and banner flash on any server error. Select opens details, Back pauses or resumes.
* **Controls** turn maintenance mode and open registration on or off, change the Spark AI daily limit and clear the error log. Select chooses, then hold Select to confirm. Four settings change at once with no confirmation: **Refresh speed** (Fast, Normal, Battery), **Error alerts** on or off, **Smooth edges** on or off, and **Refresh everything**.

The small dot beside the page dots shows the server state, and turns amber while the badge is talking to the server.

## Speed

Every time the badge asks the server for new data the screen pauses for a moment. This version asks less often (the error list is checked every few seconds on the Errors page and less often elsewhere), waits until you stop pressing buttons, and skips redrawing work it has already done. If you want it even smoother, set Refresh speed to Battery. Smooth edges is off by default because it makes every frame slower.

## Setup

`config.py` in this folder holds the server address and the private monitor key. Keep that file to yourself.

The app icon must be a 24 x 24 PNG called `icon.png`. A bigger image shows as a blank default icon in the menu.
