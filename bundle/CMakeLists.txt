# ------------------------------------------------------------------------- #
# obsForge Bundle             #
# ------------------------------------------------------------------------- #

# Check for minimim cmake requirement
cmake_minimum_required( VERSION 3.20 FATAL_ERROR )

find_package(ecbuild 3.5 REQUIRED HINTS ${CMAKE_CURRENT_SOURCE_DIR} ${CMAKE_CURRENT_SOURCE_DIR}/../ecbuild)

project(obsForge-bundle VERSION 1.0.0 LANGUAGES C CXX Fortran )

include(GNUInstallDirs)
enable_testing()

# Build type.
if(NOT CMAKE_BUILD_TYPE MATCHES "^(Debug|Release|RelWithDebInfo|MinSizeRel)$")
  message(STATUS "Setting build type to 'Release' as none was specified.")
  set(CMAKE_BUILD_TYPE
      "Release"
      CACHE STRING "Choose the type of build." FORCE)
  set_property(CACHE CMAKE_BUILD_TYPE PROPERTY STRINGS "Debug" "Release"
                                               "MinSizeRel" "RelWithDebInfo")
endif()

# Find dependencies.
find_package(Python3 REQUIRED COMPONENTS Interpreter)

# Include ecbuild_bundle macro
include( ecbuild_bundle )

# Enable MPI
set( ENABLE_MPI ON CACHE BOOL "Compile with MPI" )

# Initialize bundle
# -----------------
ecbuild_bundle_initialize()

option( ON_NOAA_HPC "Build with NOAA HPC specific settings" OFF )

# BUILD_JEDI=OFF uses jedicmake, bufr-query, oops and ioda already installed
# where CMAKE_PREFIX_PATH points, such as in the CI container.
# BUILD_OBSFORGE=OFF builds only those libraries, to make that container.
option( BUILD_JEDI "Build jedicmake, bufr-query, oops and ioda from sorc/" ON )
option( BUILD_OBSFORGE "Build obsForge, obsforge-utils and da-utils" ON )

# jedi-cmake
if( BUILD_JEDI )
  ecbuild_bundle( PROJECT jedicmake SOURCE "../sorc/jedicmake" )
  include( jedicmake/cmake/Functions/git_functions.cmake )
endif()

# turn off optional OOPS toy models
option( ENABLE_LORENZ95_MODEL "Build LORENZ95 toy model" OFF )
option( ENABLE_QG_MODEL "Build QG toy model" OFF )

option( SKIP_DOWNLOAD_TEST_DATA "Skip download of test data tarball" OFF )
option(ENABLE_IODA_DATA "Obtain ioda test data from ioda-data repository (vs tarball)" ON)

if( BUILD_JEDI )
  # EMC BUFR-query library
  ecbuild_bundle( PROJECT bufr-query SOURCE "../sorc/bufr-query" )

  # Core JEDI repositories
  ecbuild_bundle( PROJECT oops SOURCE "../sorc/oops" )
  #ecbuild_bundle( PROJECT vader SOURCE "../sorc/vader" )
  #ecbuild_bundle( PROJECT saber SOURCE "../sorc/saber" )
  ecbuild_bundle( PROJECT ioda SOURCE "../sorc/ioda" )
else()
  # The installed packages link targets they do not find themselves: bufr_query
  # finds none of its dependencies, oops uses NetCDF C but finds only Fortran,
  # and ioda uses bufr_query and Python3 without finding them. Building them in
  # the bundle found these already, so find them here before the projects below.
  find_package( jedicmake REQUIRED )
  find_package( MPI REQUIRED COMPONENTS C CXX Fortran )
  find_package( Eigen3 REQUIRED NO_MODULE )
  find_package( bufr REQUIRED )
  find_package( gsl-lite REQUIRED )
  find_package( NetCDF REQUIRED COMPONENTS C CXX Fortran )
  find_package( Python3 REQUIRED COMPONENTS Interpreter Development.Module )
  find_package( bufr_query REQUIRED )
  # Found here so that every project below can link their targets: da-utils
  # links ioda_engines but finds only oops.
  find_package( oops REQUIRED )
  find_package( ioda REQUIRED )
endif()

if( BUILD_OBSFORGE )
  # Build JEDI/DA or other peripherals
  ecbuild_bundle( PROJECT obsforge-utils SOURCE "../utils" )
  ecbuild_bundle( PROJECT da-utils SOURCE "../sorc/da-utils" )

  # obsForge
  ecbuild_bundle( PROJECT obsForge SOURCE "../")
endif()

# Finalize bundle
# ---------------
ecbuild_bundle_finalize()
