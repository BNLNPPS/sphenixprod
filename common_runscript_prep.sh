#!/usr/bin/env bash

## Logging details
echo Hostname: `hostname`
echo Working directory: $_CONDOR_SCRATCH_DIR
echo Timestamp at start of script
echo $(date)
echo "Calling script is $0"
echo "This script is ${BASH_SOURCE[0]}"
echo "Full argument list:"
echo $@


# Fun4All_SingleStream_Combiner.C        \(${nevents},${runnumber},\"${outdir}\",\"${histdir}\",\"${outbase}\",${neventsper},\"${dbtag}\",\"${gl1file}\",\"${ebdcfile}\",\"${inttfile}\",\"${mvtxfile}\",\"${tpotfile}\"\);
# Fun4All_Prdf_Combiner.C                \(${nevents},\"${daqhost}\",\"${outbase}\",\"${outdir}\"\)
# Fun4All_SingleJob0.C                   \(${nevents},${run},\"${logbase}.root\",\"${dbtag}\",\"infile.list\"\);  status_f4a=$?
# Fun4All_JobA.C                         \(${nevents},\"${logbase}.root\",\"${dbtag}\",\"infile.list\"\);  status_f4a=$?
# Fun4All_Year2_Fitting.C                \(${nevents},\"${infile}\",\"${outfile}\",\"${outhist}\",\"${dbtag}\"\)

### Argument order is informed by what the order variables are needed, and the signatures of the Fun4All macros
ARG_COUNT=17
if [ "$#" -lt $ARG_COUNT ]  ; then
    echo "Error: Incorrect number of arguments."
    echo "Expected $ARG_COUNT [+1], but received $#."
    echo "Usage: $0 <buildarg> <dataset> <intriplet> <dsttype> <run> <seg> <daqhost> <inputs>"
    echo "       <nevents> <outdir> <histdir> <outbase> <neventsper> <dbtag>"
    echo "       <logbase> <logdir> <condor_rsync> [dbid]"
    exit 2
fi

# Parse arguments using shift
buildarg="$1"; shift
dataset="$1"; shift
intriplet="$1"; shift
dsttype="$1"; shift
run="$1"; shift
seg="$1"; shift
daqhost="$1"; shift
inputs="$1"; shift
nevents="$1"; shift
outdir="$1"; shift
histdir="$1"; shift
outbase="$1"; shift
neventsper="$1"; shift
dbtag="$1"; shift
logbase="$1"; shift
logdir="$1"; shift
condor_rsync="$1"; shift       # Corresponds to {payload}
dbid=${1:--1};shift            # for prod db, -1 means no dbid (should produce an error soon)
export PRODDB_DBID=$dbid

# Optional QA output identity, supplied by rules with params.qadbtag.
if [[ -n ${QA_OUTTRIPLET:-} ]]; then
    qadbtag=${QA_DBTAG}
    qaouttriplet=${QA_OUTTRIPLET}
    qaoutfile="HIST_${logbase/${PRIMARY_OUTTRIPLET}/${QA_OUTTRIPLET}}.root"
    qahistdir=${histdir/${PRIMARY_OUTTRIPLET}/${QA_OUTTRIPLET}}
    qaoutdir=${outdir/${PRIMARY_OUTTRIPLET}/${QA_OUTTRIPLET}}
fi

# Variables for all run scripts
echo "---------------------------------------------"
echo "Processing job with the following parameters:"
echo "---------------------------------------------"
echo "Environment:"
echo "Build argument (buildarg):             $buildarg"
echo "---------------------------------------------"
echo "Input sources:"
echo "Dataset:                               $dataset"
echo "intriplet (db lingo: 'tag'):           $intriplet"
echo "Input type (dsttype):                  $dsttype"
echo "Run number (run):                      $run"
echo "Segment number (seg):                  $seg"
echo "DAQ host, leaf (daqhost)               $daqhost"
echo "Input mode (inputs):                   $inputs (all segments or seg0 only, or list in some cases)"
echo "---------------------------------------------"
echo "Macro arguments:"
echo "Number of events to process (nevents): $nevents"
echo "Output directory (outdir):             $outdir"
echo "Histogram directory (histdir):         $histdir"
echo "Output base name (outbase):            $outbase"
echo "Events per output file (neventsper):   $neventsper"
echo "DB Tag (dbtag):                        $dbtag"
echo "---------------------------------------------"
# <condor_rsync> [dbid]"nevents="$1"; shift
echo "Logs:"
echo "Log base name (logbase):               $logbase"
echo "Log directory (logdir):                $logdir"
echo "---------------------------------------------"
echo "Files/directories to stage in (condor_rsync):"
echo "$condor_rsync"
echo "---------------------------------------------"
echo "Job database id (dbid):                $dbid"
echo "---------------------------------------------"

## Make sure logfiles are kept even when receiving a signal
## KK: FIXME: Untested and not used enough
sighandler()
{
mv ${logbase}.out ${logdir#file:/}
mv ${logbase}.err ${logdir#file:/}
}
trap sighandler SIGTERM
trap sighandler SIGSTOP
trap sighandler SIGINT
# SIGKILL can't be trapped

# stage in the payload files
condor_rsync=`echo $condor_rsync|sed 's/,/ /g'` # Change from comma separation
cd $_CONDOR_SCRATCH_DIR
echo Copying payload data to `pwd`
for f in ${condor_rsync}; do
    cp --verbose -r  $f .
done
echo "---------------------------------------------"

export USER="$(id -u -n)"
export LOGNAME=${USER}
export HOME=/sphenix/u/${USER}

OS=$( grep ^PRETTY_NAME /etc/os-release | sed 's/"//g'| cut -f2- -d'=' ) # Works better, though still mostly for RHEL
if [[ $OS == "" ]]; then
    echo "Unable to determine OS version."
else
    # Set up environment
    if [[ "$_CONDOR_JOB_IWD" =~ "/Users/eickolja" ]]; then
        source /Users/eickolja/sphenix/sphenixprod/mac_this_sphenixprod.sh
    elif [[ $OS =~ "AlmaLinux" ]]; then
        echo "Setting up Production software for ${OS}"
        source /opt/sphenix/core/bin/sphenix_setup.sh -n "$buildarg"
        setup_status=$?
        if (( setup_status != 0 )); then
            echo "Error: sPHENIX setup for build '$buildarg' failed with status $setup_status."
            exit 3
        fi
        if [[ -z $buildarg || ${OFFLINE_MAIN:-} != *"$buildarg"* ]]; then
            echo "Error: sPHENIX setup for build '$buildarg' produced OFFLINE_MAIN='${OFFLINE_MAIN:-}'."
            exit 4
        fi
    else
	echo "Unsupported OS $OS"
	exit 3
    fi
fi

if [ -e odbc.ini ]; then
echo export ODBCINI=./odbc.ini
     export ODBCINI=./odbc.ini
else
     echo No odbc.ini file detected.  Using system odbc.ini
fi

shopt -s nullglob
jsonfound="$(echo *.json)"
shopt -u nullglob
if [[ -n $jsonfound ]]; then
    echo "Found json file(s):"
    ls -la *.json
else
    echo "No .json files found."
fi
if [ -e sPHENIX_newcdb_test.json ]; then
    echo "... setting user provided conditions database config"
    export NOPAYLOADCLIENT_CONF=./sPHENIX_newcdb_test.json
fi
echo NOPAYLOADCLIENT_CONF=${NOPAYLOADCLIENT_CONF}

## Mark job as started in the production database
echo "Marking job dbid=${PRODDB_DBID} as started in production DB"
python sphenixdbutils.py jobstarted

echo "---------------------------------------------"
echo "Offline main "${OFFLINE_MAIN}
echo pwd is `pwd`
echo ls -lha
ls -lha
# printenv
echo "---------------------------------------------"
return 0
