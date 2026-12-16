# hab-wspr
Following is the original readme with basic setup info, source: https://github.com/sm3ulc/hab-wspr

my notes starts below:  ////// End of original readme /////

Read about the latest updates at the very end of this page


## High altittude ballon tracking via WS

The software webscrapes data from wsprnet.org, filter out calls from the balloons and decode additional telemetry. Currently the script supports upload to:

* habhub tracker ( https://tracker.habhub.org/ )
* aprs-fi ( https://aprs.fi ).

There are existing functions to load/save flightdata from csv/wsprnet-archive-files.
( http://wsprnet.org/drupal/downloads )

The protocol for the telemetry is described here:

* https://qrp-labs.com/flights/s4.html


# Installation

First clone the repo:

<pre>
git clone https://github.com/sm3ulc/hab-wspr
</pre>

The package requires some extra modules that need to be installed via pip or similar

<pre>
apt install python3-httplib2 python3-requests python3-bs4
</pre>


For windows users install anaconda with python 3.

<pre>
pip install httplib2
pip install bs4
</pre>

# Configuration

Edit balloon.ini and add aprs-is user etc. Add balloons on the format:

<pre>
[ habhub name, aprs-wspr-call, band in mhz, channel, timeslot, datetime, html_push, aprs-ssid, aprs_comment]
</pre>


**habhub name** = fancy name to use on habhub

**aprs-wspr-call** = call to use for aprs data

**band in mhz** - band to use, i.e 20m band is 14 Mhz

**channel** - channelnumber 0 to 15

**timeslot** - 0 to disable use of timeslots. 1-5, use correspondent slot 00, 02, 04 etc.

**datetime** - starttime in isoformat to calculate duration

**html_push** 1 to push html page otherwise 0, ONLY for one balloon

**aprs-ssid** - the ssid to use with aprs-call

**aprs_comment** - comment to use for comment in aprs-packet


To run on linux: (with default config file balloon.ini)

<pre>
python3 webscrape.py
</pre>


The scripts work with a database in sqlite. It can be used to do all kinds of output/export like checking the last sent spots:

<pre>
sqlite3 wsprdb.db 'select * from sentspots order by time_sent desc limit 30'
</pre>

# Testing

Adjust your balloon.ini or other configfile like test.ini.

Goto http://wsprnet.org/drupal/downloads or

<pre>
wget http://wsprnet.org/archive/wsprspots-2019-12.csv.gz
</pre>

Extract data from archive and append filtered spots to spots.csv in and then process. 

<pre>
python3 webscrape.py --archive wsprspots-2019-12.csv.gz  --conf test.ini	 
</pre>

Read csv-file from spots.csv and process. 

<pre>
python3 webscrape.py --csv spots.csv
</pre>

/////////////////// End of original readme /////////////////////<br><br>

## Edit those lines to fit your setup<br>

in webscrape.py change two lines to match the band you are using for your balloon<br>
Line 42 change this to the band you are using in meters, like 10, 12 or 20 <br>
around line 170 look for  "if re.match('28.*', row[2]):" set this to the band you are using in Mhz<br>
 
 and in telemetry.py around line 640 "if re.match('28.*', row[2]):"  set what hf-band you are using in Mhz<br>

In the html file, insert you google map key in line 16, edit Line 7, then search for "var baseLng =" and <br>
"var contentString =" and edit to your liking<br>

Im using www.qsl.net :s ftp to upload and view my own map<br>

## Anaconda Python

To use this pythonscript on windows I use Anaconda Python which you can download here

https://www.anaconda.com/download/success

After install, in Anaconda Navigator open a Terminal window - see pic, go to base (root) Terminal like in this picture and do the install of the libs

pip install httplib2

pip install bs4

pip install python-dateutil

<img width="1600" height="900" alt="Anaconda Terminal " src="https://github.com/user-attachments/assets/0cc793fb-1040-49a2-80c4-0f82f18e095c" />

Then instead of runing the full Anaconda you can just call the core component of Anaconda with a small .bat filet containing the following lines, 
edit to your preference, a scrape.bat file is distributed with this rep. <br><br>
call C:\Users\i3\anaconda3\Scripts\activate C:\Users\i3\Anaconda3 <br>
cd C:\Users\i3\Dropbox\Hab Wspr upload-10m\webscraper <br>
call C:\Users\i3\anaconda3/python.exe "webscrape.py" <br>
PAUSE <br><br>

## DG4NOB upgrade

Stefan aded some filtering which makes it possible to set a fixed voltage within the tracker code to only let the "correct" voltage through - 
see balloon.ini and readme of the ict tracker, also instructions inside TelemFunctions.h of the ict tracker code to set a fixed voltage

## Bugfix and AI upgrade

With the help of Ai and Eduard/YO3ICT I managed to fix a couple of bugs and improve the script a bit.

Bugfixes / Uppgrades:<br>

The wspr database we scrape the data from have evolved over time and had from the begining 12 rows of data but does at the moment have 14 rows, the script throwed a complaint about this, though it worked fine - its now been fixed, tnx Eduard for figuring the last part out.<br>

The daycount in the original html uploader was set to a fixed 30 day month, it did not count Feb as 28 or take leap years in account etc, its now been fixed and use a library to handle this, this lib is already in most distros but you might need to: pip install python-dateutil <br>
Now your duration will correctly show things like:<br>
1mo 2d instead of 1mo 0d (when crossing real month boundaries)<br>
February handled correctly (28/29 days)<br>
No long-term drift<br>

Added features.<br>

You can set a frequency span in balloon.ini which you can filter out and make sure that just your balloon data within a specific and narrow freq span in wspr bandpass gets through and decoded, this is important as the balloons in air at have skyrocketed over the last couple of years, thanks to the easy to build Traquito, there can be up to 4 balloons using the same "channel" at the same time only divided by frequency.<br>

The html map now automaticly change colour every time it crosses over release longitude, making it easier to keep track of the laps.<br>

A degree of gps jaming detection, when flying over warzones where there is ongoing jaming - fake gps signals, the balloons can usually pick up the incorrectly transmitted gps signal, this mostly results in a fixed "jaming altitude" I have detected about 20 altitudes used, when any of those altitudes is detected it will show on the map as a fixed alt of 12345 meters, will probably revaluate this in the future, next I will looks how a balloon behaves when in an such area now that I have the sanetyfilter in place.<br>

20260510
Fixed datetime error: DeprecationWarning: The default datetime adapter is deprecated as of Python 3.12; see the sqlite3 documentation for suggested replacement recipes cur.execute("INSERT INTO newspots VALUES(?,?,?,?,?,?,?,?,?,?)", (row))

20260531 Sanity filter added in telemetry.py, ignores +-1° jumps within 10 minutes<br>
20260604 Sanity filter improvement, handle dateline crossing correctly<br>
20260605 Sanity filter improvement, changed from block over 1° jump  (> 1.0) to block 1° and up (>= 1.0)<br>
20260610 Sanity filter improvement, Relaxing filter above 85°N, also tweaking filter to >= 0.9° <85° <br>

20260624 Instead of fixed upploader name in balloon.ini "habhub_callsign" now uses actual WSPR rx stations that heard the balloon<br>

20260706 Additional filtering, this ads a 6 grid filter to be put in balloon.ini to help discard GPS jammed positions<br>

20260710 GPS jaming detection improved, known jamed altitudes are now discarded, fake alts can be added to balloon.ini<br>

20260711 Bugfixes and lots more blacklist_grids and altitudes are added<br>

20260808 Tidying up the rejected altitudes code, rounding lat long to 4 decimals in html upload, more blacklist_grids/altitudes added.<br>

20260913 Reworked filtering, now using time and speed o filter out bogus spots, more blacklisted grids and altitudes added.<br>

20261017 Aded 30 distinct colours to the trace of the balloon in the .html <br>
















