#pragma once

#include <cmath>
#include <cstdint>
#include <netcdf>    // NOLINT (using C API)
#include <regex>
#include <string>
#include <vector>

#include "eckit/config/LocalConfiguration.h"

#include <Eigen/Dense>    // NOLINT

#include "ioda/Group.h"
#include "ioda/ObsGroup.h"

#include "oops/util/missingValues.h"

#include "NetCDFToIodaConverter.h"
#include "superob.h"  // NOLINT

namespace obsforge {

  // Converter for the SWOT KaRIn L2 LR SSH (Expert) swath product.
  // The observations come from a 2D swath (num_lines x num_pixels) instead of a nadir track.
  //
  // Two modes, selected by the provider:
  // - SWOT     : absoluteDynamicTopography, same obs space as Rads2Ioda.
  //              Requires "error ratio", the obs outside of the window are redated.
  // - SWOTWAVE : significantWaveHeight (swh_karin), with the KaRIn uncertainty as obs error
  //              and extra wave/wind metadata. No "error ratio" and no redating.
  class Swot2Ioda : public NetCDFToIodaConverter {
   public:
    explicit Swot2Ioda(const eckit::Configuration & fullConfig, const eckit::mpi::Comm & comm)
      : NetCDFToIodaConverter(fullConfig, comm) {
      std::string provider;
      fullConfig.get("provider", provider);
      isWave_ = (provider == "SWOTWAVE");
      variable_ = isWave_ ? "significantWaveHeight" : "absoluteDynamicTopography";
    }

    // Read netcdf file and populate iodaVars
    obsforge::preproc::iodavars::IodaVars providerToIodaVars(const std::string fileName) final {
      oops::Log::info() << "Processing files provided by SWOT (KaRIn), "
                        << variable_ << std::endl;

      const float missingFloat = util::missingValue<float>();

      // Redating is for the ADT only, it requires the obs. error ratio (meters per day)
      float errRatio = 0.0;
      bool doRedate = false;
      if (isWave_) {
        if (fullConfig_.has("error ratio")) {
          oops::Log::warning() << "'error ratio' is ignored for " << variable_
                               << ", no redating" << std::endl;
        }
      } else {
        //  Abort the case where the 'error ratio' key is not found
        ASSERT(fullConfig_.has("error ratio"));
        fullConfig_.get("error ratio", errRatio);
        // Convert errRatio from meters per day to meters per second
        errRatio /= 86400.0;
        doRedate = true;
      }

      // SSHA field (ADT only): ssha_karin_2 (model wet troposphere, default) or ssha_karin
      // (radiometer). Any other field (e.g. ssh_karin, relative to the ellipsoid) would not
      // give an ADT
      std::string sshaName;
      if (!isWave_) {
        sshaName = fullConfig_.getString("ssha variable", "ssha_karin_2");
        ASSERT(sshaName == "ssha_karin" || sshaName == "ssha_karin_2");
      }

      // Set the int metadata names
      std::vector<std::string> intMetadataNames = {"cycle", "pass", "mission", "oceanBasin"};

      // Set the float metadata names, mdt and crossTrackDistance must be the first two
      std::vector<std::string> floatMetadataNames = {"mdt", "crossTrackDistance"};
      if (isWave_) {
        floatMetadataNames.insert(floatMetadataNames.end(),
                                  {"significantWaveHeightModel", "meanWavePeriod",
                                   "meanWaveDirection", "windSpeed", "distanceToCoast"});
      }
      const size_t nMeta = floatMetadataNames.size();
      const size_t iDir = 4;  // index of meanWaveDirection (wave only, circular average)

      // Open the NetCDF file in read-only mode
      netCDF::NcFile ncFile(fileName, netCDF::NcFile::read);
      oops::Log::info() << "Reading... " << fileName << std::endl;

      // Reformat the reference time: "seconds since 2000-01-01 00:00:00.0"
      std::string timeUnits;
      ncFile.getVar("time").getAtt("units").getValues(timeUnits);
      std::regex dateRegex(R"(seconds since (\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2}))");
      std::smatch match;
      const bool foundRefDate = std::regex_search(timeUnits, match, dateRegex);
      ASSERT(foundRefDate);
      std::string refDate = "seconds since " + match.str(1) + "T" + match.str(2) + "Z";

      // Swath dimensions
      const int nLines = ncFile.getDim("num_lines").getSize();
      const int nPixels = ncFile.getDim("num_pixels").getSize();
      const size_t nSwath = static_cast<size_t>(nLines) * nPixels;

      // Nothing to read in an empty granule
      if (nSwath == 0) {
        oops::Log::warning() << "Empty swath in " << fileName << std::endl;
        obsforge::preproc::iodavars::IodaVars iodaVars(0, 1, floatMetadataNames, intMetadataNames);
        iodaVars.referenceDate_ = refDate;
        return iodaVars;
      }

      // Read and unpack the swath fields, valid is false wherever a field needed by the
      // observation is missing
      std::vector<bool> valid(nSwath, true);
      std::vector<double> lat = readSwathVar<int32_t>(ncFile, "latitude", &valid);
      std::vector<double> lon = readSwathVar<int32_t>(ncFile, "longitude", &valid);

      // Metadata, each with its own validity, in the order of floatMetadataNames
      std::vector<std::vector<double>> meta1d(nMeta);
      std::vector<std::vector<bool>> metaValid1d(nMeta, std::vector<bool>(nSwath, true));
      meta1d[0] = readSwathVar<int16_t>(ncFile, "mean_dynamic_topography", &metaValid1d[0]);
      meta1d[1] = readSwathVar<float>(ncFile, "cross_track_distance", &metaValid1d[1]);
      if (isWave_) {
        meta1d[2] = readSwathVar<uint16_t>(ncFile, "swh_model", &metaValid1d[2]);
        meta1d[3] = readSwathVar<int16_t>(ncFile, "mean_wave_period_t02", &metaValid1d[3]);
        meta1d[4] = readSwathVar<uint16_t>(ncFile, "mean_wave_direction", &metaValid1d[4]);
        meta1d[5] = readSwathVar<uint16_t>(ncFile, "wind_speed_karin", &metaValid1d[5]);
        meta1d[6] = readSwathVar<int16_t>(ncFile, "distance_to_coast", &metaValid1d[6]);
      } else {
        // The ADT needs the MDT, and a missing metadata rejects the obs
        for (size_t k = 0; k < nMeta; k++) {
          for (size_t n = 0; n < nSwath; n++) {
            if (!metaValid1d[k][n]) valid[n] = false;
          }
        }
      }

      // Observed field and its quality flags
      std::vector<double> ssha, xover, swh, swhErr;
      std::vector<uint32_t> sshaQual, swhQual;
      std::vector<uint8_t> xoverQual;
      if (isWave_) {
        swh = readSwathVar<uint16_t>(ncFile, "swh_karin", &valid);
        swhErr = readSwathVar<uint16_t>(ncFile, "swh_karin_uncert", &valid);
        swhQual = readSwathFlag<uint32_t>(ncFile, "swh_karin_qual", nSwath);
      } else {
        ssha = readSwathVar<int32_t>(ncFile, sshaName, &valid);
        xover = readSwathVar<int32_t>(ncFile, "height_cor_xover", &valid);
        sshaQual = readSwathFlag<uint32_t>(ncFile, sshaName + "_qual", nSwath);
        xoverQual = readSwathFlag<uint8_t>(ncFile, "height_cor_xover_qual", nSwath);
      }

      // Surface flags, 0 is open ocean/no ice/no rain. Fill values are non-zero and are
      // rejected as well.
      std::vector<uint8_t> surfaceFlag =
        readSwathFlag<uint8_t>(ncFile, "ancillary_surface_classification_flag", nSwath);
      std::vector<uint8_t> iceFlag = readSwathFlag<uint8_t>(ncFile, "dynamic_ice_flag", nSwath);
      std::vector<uint8_t> rainFlag = readSwathFlag<uint8_t>(ncFile, "rain_flag", nSwath);

      // Time is only a function of the along track line
      std::vector<double> time(nLines);
      ncFile.getVar("time").getVar(time.data());
      double timeFillValue;
      ncFile.getVar("time").getAtt("_FillValue").getValues(&timeFillValue);

      // Cycle and pass numbers
      int cycle;
      ncFile.getAtt("cycle_number").getValues(&cycle);
      int pass;
      ncFile.getAtt("pass_number").getValues(&pass);

      // Rejected KaRIn swh quality bits: bad_not_usable, degraded, bad_outside_of_range,
      // bad_very_large_attitude, bad_karin_telem
      const uint32_t swhBadBits = 2147483648u | 1073741824u | 536870912u | 33554432u | 16777216u;

      // Fields on the 2D swath
      // ADT: obs = SSHA + crossover calibration + MDT, obs error is a constant
      // SWH: obs = swh_karin, obs error = swh_karin_uncert
      using Float2D = std::vector<std::vector<float>>;
      using Mask2D = std::vector<std::vector<int>>;
      Mask2D mask(nLines, std::vector<int>(nPixels));
      Float2D obs2d(nLines, std::vector<float>(nPixels));
      Float2D err2d(nLines, std::vector<float>(nPixels));
      Float2D lat2d(nLines, std::vector<float>(nPixels));
      Float2D lon2d(nLines, std::vector<float>(nPixels));
      std::vector<std::vector<double>> seconds2d(nLines, std::vector<double>(nPixels));
      std::vector<Float2D> meta2d(nMeta, Float2D(nLines, std::vector<float>(nPixels)));
      std::vector<Mask2D> metaValid2d(nMeta, Mask2D(nLines, std::vector<int>(nPixels)));

      size_t index = 0;
      for (int i = 0; i < nLines; i++) {
        for (int j = 0; j < nPixels; j++) {
          lat2d[i][j] = static_cast<float>(lat[index]);
          // longitude from [0, 360) to [-180, 180)
          lon2d[i][j] = static_cast<float>(lon[index] >= 180.0 ? lon[index] - 360.0 : lon[index]);
          seconds2d[i][j] = time[i];
          for (size_t k = 0; k < nMeta; k++) {
            metaValid2d[k][i][j] = metaValid1d[k][index] ? 1 : 0;
            meta2d[k][i][j] = metaValid2d[k][i][j] ? static_cast<float>(meta1d[k][index])
                                                   : missingFloat;
          }

          // QC specific to the observed field
          bool obsOk;
          if (isWave_) {
            obs2d[i][j] = static_cast<float>(swh[index]);
            err2d[i][j] = static_cast<float>(swhErr[index]);
            obsOk = (swhQual[index] & swhBadBits) == 0 && err2d[i][j] > 0.0 &&
                    obs2d[i][j] >= 0.0 && obs2d[i][j] <= 25.0;
          } else {
            obs2d[i][j] = static_cast<float>(ssha[index] + xover[index] + meta1d[0][index]);
            err2d[i][j] = 0.1;  // only within DA window
            obsOk = sshaQual[index] == 0 && xoverQual[index] == 0 &&
                    obs2d[i][j] > -4.0 && obs2d[i][j] < 4.0;
          }

          // Basic QC
          mask[i][j] = (valid[index] && time[i] != timeFillValue &&
                        surfaceFlag[index] == 0 && iceFlag[index] == 0 && rainFlag[index] == 0 &&
                        obsOk) ? 1 : 0;
          index++;
        }
      }

      // Superobing over (stride x stride) boxes of swath pixels
      if ( fullConfig_.has("binning") ) {
        // Average the longitude (and the wave direction) as unit vectors to avoid the
        // discontinuity at 180/360 degrees. Done in double precision so that the float
        // results do not depend on the compiler's single precision trigonometric functions.
        std::vector<std::vector<double>> coslon2d(nLines, std::vector<double>(nPixels));
        std::vector<std::vector<double>> sinlon2d(nLines, std::vector<double>(nPixels));
        std::vector<std::vector<double>> cosdir2d, sindir2d;
        if (isWave_) {
          cosdir2d.assign(nLines, std::vector<double>(nPixels));
          sindir2d.assign(nLines, std::vector<double>(nPixels));
        }
        index = 0;
        for (int i = 0; i < nLines; i++) {
          for (int j = 0; j < nPixels; j++) {
            coslon2d[i][j] = std::cos(lon[index] * M_PI / 180.0);
            sinlon2d[i][j] = std::sin(lon[index] * M_PI / 180.0);
            if (isWave_) {
              cosdir2d[i][j] = std::cos(meta1d[iDir][index] * M_PI / 180.0);
              sindir2d[i][j] = std::sin(meta1d[iDir][index] * M_PI / 180.0);
            }
            index++;
          }
        }

        // Metadata are averaged over the valid obs of the bin that also have a valid metadata.
        // For the ADT the metadata are required, so this is the obs mask.
        std::vector<Mask2D> metaMask2d(nMeta, Mask2D(nLines, std::vector<int>(nPixels)));
        for (size_t k = 0; k < nMeta; k++) {
          for (int i = 0; i < nLines; i++) {
            for (int j = 0; j < nPixels; j++) {
              metaMask2d[k][i][j] = mask[i][j] * metaValid2d[k][i][j];
            }
          }
        }

        coslon2d = binSwath(coslon2d, mask);
        sinlon2d = binSwath(sinlon2d, mask);
        obs2d = binSwath(obs2d, mask);
        if (isWave_) {
          err2d = binSwath(err2d, mask);
          cosdir2d = binSwath(cosdir2d, metaMask2d[iDir]);
          sindir2d = binSwath(sindir2d, metaMask2d[iDir]);
        }
        lat2d = binSwath(lat2d, mask);
        seconds2d = binSwath(seconds2d, mask);
        for (size_t k = 0; k < nMeta; k++) {
          if (isWave_ && k == iDir) continue;
          meta2d[k] = binSwath(meta2d[k], metaMask2d[k]);
        }

        // Bins with less than "min number of obs" are set to -9999
        const size_t nRows = obs2d.size();
        const size_t nCols = obs2d[0].size();
        mask.assign(nRows, std::vector<int>(nCols));
        lon2d.assign(nRows, std::vector<float>(nCols));
        if (isWave_) meta2d[iDir].assign(nRows, std::vector<float>(nCols));
        for (size_t i = 0; i < nRows; i++) {
          for (size_t j = 0; j < nCols; j++) {
            mask[i][j] = (obs2d[i][j] != -9999.0) ? 1 : 0;
            lon2d[i][j] = static_cast<float>(std::atan2(sinlon2d[i][j], coslon2d[i][j]) * 180.0 / M_PI);
            if (isWave_) {
              if (cosdir2d[i][j] == -9999.0) {
                meta2d[iDir][i][j] = missingFloat;
              } else {
                double direction = std::atan2(sindir2d[i][j], cosdir2d[i][j]) * 180.0 / M_PI;
                if (direction < 0.0) direction += 360.0;
                meta2d[iDir][i][j] = static_cast<float>(direction);
              }
            }
            for (size_t k = 0; k < nMeta; k++) {
              if (isWave_ && k == iDir) continue;
              if (meta2d[k][i][j] == -9999.0) meta2d[k][i][j] = missingFloat;
            }
          }
        }
      }

      // Number of valid obs
      int nobs = 0;
      for (const auto & row : mask) {
        for (const int m : row) nobs += m;
      }

      // Create instance of iodaVars object
      obsforge::preproc::iodavars::IodaVars iodaVars(nobs, 1, floatMetadataNames, intMetadataNames);
      iodaVars.referenceDate_ = refDate;

      // Mission index, continues the altimeter list of Rads2Ioda
      const int missionIndex = 8;
      iodaVars.strGlobalAttr_["mission_index"] = "SWOT = " + std::to_string(missionIndex);
      if (!isWave_) iodaVars.strGlobalAttr_["ssha_variable"] = sshaName;
      std::string references;
      ncFile.getAtt("references").getValues(references);
      iodaVars.strGlobalAttr_["references"] = references;

      // Store into eigen arrays
      int loc = 0;
      for (size_t i = 0; i < mask.size(); i++) {
        for (size_t j = 0; j < mask[0].size(); j++) {
          if (mask[i][j] == 0) continue;
          iodaVars.longitude_(loc) = lon2d[i][j];
          iodaVars.latitude_(loc)  = lat2d[i][j];
          iodaVars.datetime_(loc)  = static_cast<int64_t>(std::round(seconds2d[i][j]));
          iodaVars.obsVal_(loc)    = obs2d[i][j];
          // ADT: constant (not binned), SWH: KaRIn 1-sigma uncertainty
          iodaVars.obsError_(loc)  = isWave_ ? err2d[i][j] : 0.1;
          iodaVars.preQc_(loc)     = 0;
          // Store optional metadata, set ocean basins to -999 for now
          iodaVars.intMetadata_.row(loc) << cycle, pass, missionIndex, -999;
          for (size_t k = 0; k < nMeta; k++) {
            iodaVars.floatMetadata_(loc, k) = meta2d[k][i][j];
          }
          loc++;
        }
      }

      // Redating and adjusting Errors (ADT only)
      if (doRedate) {
        // Extract EpochTime String Format(2000-01-01T00:00:00Z)
        std::string extractedDate = iodaVars.referenceDate_.substr(14);
        if (iodaVars.datetime_.size() == 0) {
          oops::Log::info() << "datetime_ is empty" << std::endl;
        } else {
          iodaVars.reDate(windowBegin_, windowEnd_, extractedDate, errRatio);
        }
      }

      return iodaVars;
    };

   private:
    // true for provider SWOTWAVE (significantWaveHeight), false for SWOT (ADT)
    bool isWave_;

    // Superob the left and right sides of the swath separately so that the bins never
    // straddle the nadir gap, the first half of num_pixels is the left side of the swath
    template <typename T>
    std::vector<std::vector<T>> binSwath(const std::vector<std::vector<T>> & field,
                                         const std::vector<std::vector<int>> & mask) const {
      const int nLeft = field[0].size() / 2;
      std::vector<std::vector<T>> fieldLeft, fieldRight;
      std::vector<std::vector<int>> maskLeft, maskRight;
      for (size_t i = 0; i < field.size(); i++) {
        fieldLeft.emplace_back(field[i].begin(), field[i].begin() + nLeft);
        fieldRight.emplace_back(field[i].begin() + nLeft, field[i].end());
        maskLeft.emplace_back(mask[i].begin(), mask[i].begin() + nLeft);
        maskRight.emplace_back(mask[i].begin() + nLeft, mask[i].end());
      }
      std::vector<std::vector<T>> binned =
        obsforge::superobutils::subsample2D(fieldLeft, maskLeft, fullConfig_);
      std::vector<std::vector<T>> binnedRight =
        obsforge::superobutils::subsample2D(fieldRight, maskRight, fullConfig_);
      for (size_t i = 0; i < binned.size(); i++) {
        binned[i].insert(binned[i].end(), binnedRight[i].begin(), binnedRight[i].end());
      }
      return binned;
    }

    // Get a variable and check that it is defined on the (num_lines, num_pixels) swath
    netCDF::NcVar getSwathVar(const netCDF::NcFile & ncFile, const std::string & varName,
                              const size_t nSwath) const {
      netCDF::NcVar ncVar = ncFile.getVar(varName);
      ASSERT(!ncVar.isNull());
      ASSERT(ncVar.getDimCount() == 2);
      ASSERT(ncVar.getDim(0).getName() == "num_lines");
      ASSERT(ncVar.getDim(1).getName() == "num_pixels");
      ASSERT(ncVar.getDim(0).getSize() * ncVar.getDim(1).getSize() == nSwath);
      return ncVar;
    }

    // Read a (num_lines, num_pixels) flag variable as is
    template <typename T>
    std::vector<T> readSwathFlag(const netCDF::NcFile & ncFile, const std::string & varName,
                                 const size_t nSwath) const {
      std::vector<T> flag(nSwath);
      getSwathVar(ncFile, varName, nSwath).getVar(flag.data());
      return flag;
    }

    // Read a packed (num_lines, num_pixels) variable in its native type, set valid to false
    // where the fill value is found (before scaling), then apply the scale factor and offset
    // when available
    template <typename T>
    std::vector<double> readSwathVar(const netCDF::NcFile & ncFile, const std::string & varName,
                                     std::vector<bool> * valid) const {
      netCDF::NcVar ncVar = getSwathVar(ncFile, varName, valid->size());
      std::vector<T> raw(valid->size());
      ncVar.getVar(raw.data());

      const auto atts = ncVar.getAtts();
      T fillValue;
      ncVar.getAtt("_FillValue").getValues(&fillValue);
      double scaleFactor = 1.0;
      if (atts.count("scale_factor")) ncVar.getAtt("scale_factor").getValues(&scaleFactor);
      double addOffset = 0.0;
      if (atts.count("add_offset")) ncVar.getAtt("add_offset").getValues(&addOffset);

      std::vector<double> values(raw.size());
      for (size_t i = 0; i < raw.size(); i++) {
        if (raw[i] == fillValue) {
          (*valid)[i] = false;
          values[i] = 0.0;
        } else {
          values[i] = static_cast<double>(raw[i]) * scaleFactor + addOffset;
        }
      }
      return values;
    }
  };  // class Swot2Ioda
}  // namespace obsforge
