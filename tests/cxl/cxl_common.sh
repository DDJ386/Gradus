#! /bin/bash

typeset ROOT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )/../../" &> /dev/null && pwd )
typeset SCRIPT_DIR=$ROOT_DIR/scripts
typeset BUILD_DIR=$ROOT_DIR/build

source $SCRIPT_DIR/utilities.sh