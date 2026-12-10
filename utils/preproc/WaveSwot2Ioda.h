#pragma once

#include <cmath>
#include <cstdint>
#include <netcdf>    // NOLINT (using C API)
#include <regex>
#include <string>
#include <vector>

#include "eckit/config/LocalConfiguration.h"

#include <Eigen/Dense>    // NOLINT

#include "ioda/Engines/HH.h"
#include "ioda/Group.h"
#include "ioda/ObsGroup.h"

#include "oops/util/missingValues.h"

#include "NetCDFToIodaConverter.h"
#include "superob.h"  // NOLINT

namespace obsforge {

  // Converter for the significant wave height of the SWOT KaRIn L2 LR SSH (Expert) swath product.
  // Same source files as Swot2Ioda, but the wave (and wind) fields are extracted instead of the SSHA.
  // The observations come from a 2D swath (num_lines x num_pixels).
  //
  // The KaRIn quality flags are uint32 and can not be stored in the int32 integer metadata of
  // IodaVars, they are gathered and written as int64 MetaData by this class (see writeToIoda).
  class WaveSwot2Ioda : public NetCDFToIodaConverter {
   public:
    explicit WaveSwot2Ioda(const eckit::Configuration & fullConfig, const eckit::mpi::Comm & comm)
      : NetCDFToIodaConverter(fullConfig, comm) {
      variable_ = "significantWaveHeight";
    }

    // Write the IODA file with the base class, then add the int64 quality flags.
    // Hides the (non virtual) NetCDFToIodaConverter::writeToIoda.
    void writeToIoda() {
      if (inputFilenames_.empty()) {
        writeEmptyIodaFile(outputFilename_);
        return;
      }

      // Calls providerToIodaVars, which fills swhQual_ and windQual_ in the location order
      obsforge::preproc::iodavars::IodaVars iodaVarsAll = collectIodaVars();
      std::vector<int64_t> swhQualAll = gatherFlags(swhQual_);
      std::vector<int64_t> windQualAll = gatherFlags(windQual_);

      if (comm_.rank() == 0) {
        writeIodaFile(outputFilename_, &iodaVarsAll);
        ASSERT(static_cast<int>(swhQualAll.size()) == iodaVarsAll.location_);
        ASSERT(static_cast<int>(windQualAll.size()) == iodaVarsAll.location_);

        ioda::Group group =
          ioda::Engines::HH::openFile(outputFilename_, ioda::Engines::BackendOpenModes::Read_Write);
        writeLongMetadata(&group, "significantWaveHeightQualityFlag", swhQualAll);
        writeLongMetadata(&group, "windSpeedQualityFlag", windQualAll);
        oops::Log::info() << "Added int64 quality flags to " << outputFilename_ << std::endl;
      }
    }

    // Read netcdf file and populate iodaVars
    obsforge::preproc::iodavars::IodaVars providerToIodaVars(const std::string fileName) final {
      oops::Log::info() << "Processing files provided by SWOT (KaRIn), significant wave height"
                        << std::endl;

      const float missingFloat = util::missingValue<float>();
      const int64_t missingLong = util::missingValue<int64_t>();

      // Set the int metadata names, oceanBasin must be last (filled by the writer)
      std::vector<std::string> intMetadataNames = {"cycle", "pass", "mission", "oceanBasin"};

      // Set the float metadata names
      std::vector<std::string> floatMetadataNames = {"mdt", "crossTrackDistance",
                                                     "significantWaveHeightModel",
                                                     "meanWavePeriod", "meanWaveDirection",
                                                     "windSpeed", "distanceToCoast"};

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

      // Read and unpack the swath fields. The fill value is masked before scaling:
      // - valid is false wherever a field needed by the observation is missing
      // - each metadata field has its own validity, a missing metadata does not reject the obs
      std::vector<bool> valid(nSwath, true);
      std::vector<double> lat = readSwathVar<int32_t>(ncFile, "latitude", &valid);
      std::vector<double> lon = readSwathVar<int32_t>(ncFile, "longitude", &valid);
      std::vector<double> swh = readSwathVar<uint16_t>(ncFile, "swh_karin", &valid);
      std::vector<double> swhErr = readSwathVar<uint16_t>(ncFile, "swh_karin_uncert", &valid);

      std::vector<bool> mdtValid(nSwath, true), xtrackValid(nSwath, true);
      std::vector<bool> swhModelValid(nSwath, true), periodValid(nSwath, true);
      std::vector<bool> dirValid(nSwath, true), windValid(nSwath, true), coastValid(nSwath, true);
      std::vector<double> mdt = readSwathVar<int16_t>(ncFile, "mean_dynamic_topography", &mdtValid);
      std::vector<double> xtrack = readSwathVar<float>(ncFile, "cross_track_distance", &xtrackValid);
      std::vector<double> swhModel = readSwathVar<uint16_t>(ncFile, "swh_model", &swhModelValid);
      std::vector<double> period =
        readSwathVar<int16_t>(ncFile, "mean_wave_period_t02", &periodValid);
      std::vector<double> dir = readSwathVar<uint16_t>(ncFile, "mean_wave_direction", &dirValid);
      std::vector<double> wind = readSwathVar<uint16_t>(ncFile, "wind_speed_karin", &windValid);
      std::vector<double> coast = readSwathVar<int16_t>(ncFile, "distance_to_coast", &coastValid);

      // Quality flags (uint32, kept as is) and surface flags, 0 is good/open ocean/no ice/no rain.
      std::vector<uint32_t> swhQual = readSwathFlag<uint32_t>(ncFile, "swh_karin_qual", nSwath);
      std::vector<uint32_t> windQual =
        readSwathFlag<uint32_t>(ncFile, "wind_speed_karin_qual", nSwath);
      uint32_t windQualFill;
      ncFile.getVar("wind_speed_karin_qual").getAtt("_FillValue").getValues(&windQualFill);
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

      // Fields on the 2D swath
      using Float2D = std::vector<std::vector<float>>;
      using Mask2D = std::vector<std::vector<int>>;
      Mask2D mask(nLines, std::vector<int>(nPixels));
      Float2D swh2d(nLines, std::vector<float>(nPixels));
      Float2D swhErr2d(nLines, std::vector<float>(nPixels));
      Float2D lat2d(nLines, std::vector<float>(nPixels));
      Float2D lon2d(nLines, std::vector<float>(nPixels));
      std::vector<std::vector<double>> seconds2d(nLines, std::vector<double>(nPixels));
      std::vector<std::vector<int64_t>> swhQual2d(nLines, std::vector<int64_t>(nPixels));
      std::vector<std::vector<int64_t>> windQual2d(nLines, std::vector<int64_t>(nPixels));
      Mask2D windQualValid2d(nLines, std::vector<int>(nPixels));

      // Metadata fields, in the order of floatMetadataNames, with their own validity
      const std::vector<const std::vector<double> *> meta1d =
        {&mdt, &xtrack, &swhModel, &period, &dir, &wind, &coast};
      const std::vector<const std::vector<bool> *> metaValid1d =
        {&mdtValid, &xtrackValid, &swhModelValid, &periodValid, &dirValid, &windValid, &coastValid};
      const size_t nMeta = meta1d.size();
      const size_t iDir = 4;  // index of meanWaveDirection (circular average when binning)
      ASSERT(nMeta == floatMetadataNames.size());
      std::vector<Float2D> meta2d(nMeta, Float2D(nLines, std::vector<float>(nPixels)));
      std::vector<Mask2D> metaValid2d(nMeta, Mask2D(nLines, std::vector<int>(nPixels)));

      // Rejected KaRIn swh quality bits: bad_not_usable, degraded, bad_outside_of_range,
      // bad_very_large_attitude, bad_karin_telem
      const uint32_t swhBadBits = 2147483648u | 1073741824u | 536870912u | 33554432u | 16777216u;

      size_t index = 0;
      for (int i = 0; i < nLines; i++) {
        for (int j = 0; j < nPixels; j++) {
          swh2d[i][j] = static_cast<float>(swh[index]);
          swhErr2d[i][j] = static_cast<float>(swhErr[index]);
          lat2d[i][j] = static_cast<float>(lat[index]);
          // longitude from [0, 360) to [-180, 180)
          lon2d[i][j] = static_cast<float>(lon[index] >= 180.0 ? lon[index] - 360.0 : lon[index]);
          seconds2d[i][j] = time[i];
          swhQual2d[i][j] = static_cast<int64_t>(swhQual[index]);
          windQualValid2d[i][j] = (windQual[index] != windQualFill) ? 1 : 0;
          windQual2d[i][j] = windQualValid2d[i][j] ? static_cast<int64_t>(windQual[index])
                                                   : missingLong;
          for (size_t k = 0; k < nMeta; k++) {
            metaValid2d[k][i][j] = (*metaValid1d[k])[index] ? 1 : 0;
            meta2d[k][i][j] = metaValid2d[k][i][j] ? static_cast<float>((*meta1d[k])[index])
                                                   : missingFloat;
          }

          // Basic QC
          mask[i][j] = (valid[index] && time[i] != timeFillValue &&
                        (swhQual[index] & swhBadBits) == 0 &&
                        surfaceFlag[index] == 0 && iceFlag[index] == 0 && rainFlag[index] == 0 &&
                        swhErr2d[i][j] > 0.0 &&
                        swh2d[i][j] >= 0.0 && swh2d[i][j] <= 25.0) ? 1 : 0;
          index++;
        }
      }

      // Superobing over (stride x stride) boxes of swath pixels
      if ( fullConfig_.has("binning") ) {
        // Average the longitude and the wave direction as unit vectors to avoid the
        // discontinuity at 180/360 degrees. Done in double precision so that the float
        // results do not depend on the compiler's single precision trigonometric functions.
        std::vector<std::vector<double>> coslon2d(nLines, std::vector<double>(nPixels));
        std::vector<std::vector<double>> sinlon2d(nLines, std::vector<double>(nPixels));
        std::vector<std::vector<double>> cosdir2d(nLines, std::vector<double>(nPixels));
        std::vector<std::vector<double>> sindir2d(nLines, std::vector<double>(nPixels));
        index = 0;
        for (int i = 0; i < nLines; i++) {
          for (int j = 0; j < nPixels; j++) {
            coslon2d[i][j] = std::cos(lon[index] * M_PI / 180.0);
            sinlon2d[i][j] = std::sin(lon[index] * M_PI / 180.0);
            cosdir2d[i][j] = std::cos(dir[index] * M_PI / 180.0);
            sindir2d[i][j] = std::sin(dir[index] * M_PI / 180.0);
            index++;
          }
        }

        // Metadata are averaged over the valid obs of the bin that also have a valid metadata
        std::vector<Mask2D> metaMask2d(nMeta, Mask2D(nLines, std::vector<int>(nPixels)));
        Mask2D windQualMask2d(nLines, std::vector<int>(nPixels));
        for (int i = 0; i < nLines; i++) {
          for (int j = 0; j < nPixels; j++) {
            for (size_t k = 0; k < nMeta; k++) {
              metaMask2d[k][i][j] = mask[i][j] * metaValid2d[k][i][j];
            }
            windQualMask2d[i][j] = mask[i][j] * windQualValid2d[i][j];
          }
        }

        coslon2d = binSwath(coslon2d, mask);
        sinlon2d = binSwath(sinlon2d, mask);
        cosdir2d = binSwath(cosdir2d, metaMask2d[iDir]);
        sindir2d = binSwath(sindir2d, metaMask2d[iDir]);
        swhErr2d = binSwath(swhErr2d, mask);
        lat2d = binSwath(lat2d, mask);
        seconds2d = binSwath(seconds2d, mask);
        swhQual2d = binSwathOr(swhQual2d, mask);
        windQual2d = binSwathOr(windQual2d, windQualMask2d);
        for (size_t k = 0; k < nMeta; k++) {
          if (k == iDir) continue;
          meta2d[k] = binSwath(meta2d[k], metaMask2d[k]);
        }
        swh2d = binSwath(swh2d, mask);

        // Bins with less than "min number of obs" are set to -9999
        const size_t nRows = swh2d.size();
        const size_t nCols = swh2d[0].size();
        mask.assign(nRows, std::vector<int>(nCols));
        lon2d.assign(nRows, std::vector<float>(nCols));
        meta2d[iDir].assign(nRows, std::vector<float>(nCols));
        for (size_t i = 0; i < nRows; i++) {
          for (size_t j = 0; j < nCols; j++) {
            mask[i][j] = (swh2d[i][j] != -9999.0) ? 1 : 0;
            lon2d[i][j] = static_cast<float>(std::atan2(sinlon2d[i][j], coslon2d[i][j]) * 180.0 / M_PI);
            if (cosdir2d[i][j] == -9999.0) {
              meta2d[iDir][i][j] = missingFloat;
            } else {
              double direction = std::atan2(sindir2d[i][j], cosdir2d[i][j]) * 180.0 / M_PI;
              if (direction < 0.0) direction += 360.0;
              meta2d[iDir][i][j] = static_cast<float>(direction);
            }
            for (size_t k = 0; k < nMeta; k++) {
              if (k != iDir && meta2d[k][i][j] == -9999.0) meta2d[k][i][j] = missingFloat;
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
      std::string references;
      ncFile.getAtt("references").getValues(references);
      iodaVars.strGlobalAttr_["references"] = references;

      // Store into eigen arrays, the int64 flags are kept aside in the same location order
      int loc = 0;
      for (size_t i = 0; i < mask.size(); i++) {
        for (size_t j = 0; j < mask[0].size(); j++) {
          if (mask[i][j] == 0) continue;
          iodaVars.longitude_(loc) = lon2d[i][j];
          iodaVars.latitude_(loc)  = lat2d[i][j];
          iodaVars.datetime_(loc)  = static_cast<int64_t>(std::round(seconds2d[i][j]));
          iodaVars.obsVal_(loc)    = swh2d[i][j];
          iodaVars.obsError_(loc)  = swhErr2d[i][j];  // KaRIn 1-sigma uncertainty
          iodaVars.preQc_(loc)     = 0;
          // Store optional metadata, set ocean basins to -999 for now
          iodaVars.intMetadata_.row(loc) << cycle, pass, missionIndex, -999;
          for (size_t k = 0; k < nMeta; k++) {
            iodaVars.floatMetadata_(loc, k) = meta2d[k][i][j];
          }
          swhQual_.push_back(swhQual2d[i][j]);
          windQual_.push_back(windQual2d[i][j]);
          loc++;
        }
      }

      return iodaVars;
    };

   private:
    // Quality flags of all the locations processed by this PE, in the IodaVars order
    std::vector<int64_t> swhQual_;
    std::vector<int64_t> windQual_;

    // Gather a PE vector on the root PE, in the PE order (same as the base class gatherObs)
    std::vector<int64_t> gatherFlags(const std::vector<int64_t> & send) {
      const size_t root = 0;
      const size_t ntasks = comm_.size();
      int localnobs = send.size();
      std::vector<int> sizes(ntasks);
      comm_.allGather(localnobs, sizes.begin(), sizes.end());

      std::vector<int> displs(ntasks, 0);
      size_t rcvsz = sizes[0];
      for (size_t jj = 1; jj < ntasks; ++jj) {
        displs[jj] = displs[jj - 1] + sizes[jj - 1];
        rcvsz += sizes[jj];
      }

      std::vector<int64_t> recv(0);
      if (comm_.rank() == root) recv.resize(rcvsz);
      comm_.barrier();
      comm_.gatherv(send, recv, sizes, displs, root);
      return recv;
    }

    // Write an int64 MetaData variable on the Location dimension of an existing IODA file
    void writeLongMetadata(ioda::Group * group, const std::string & name,
                           const std::vector<int64_t> & values) const {
      ioda::VariableCreationParameters params;
      params.chunk = true;
      params.compressWithGZIP();
      params.setFillValue<int64_t>(util::missingValue<int64_t>());
      ioda::Variable var = group->vars.createWithScales<int64_t>("MetaData/" + name,
                                                                 {group->vars["Location"]}, params);
      Eigen::Array<int64_t, Eigen::Dynamic, 1> data(values.size());
      for (size_t i = 0; i < values.size(); i++) data(i) = values[i];
      var.writeWithEigenRegular(data);
    }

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

    // Same bins as binSwath (subsample2D), but the flags of the bin members are combined
    // with a bitwise OR. Bins without any member are set to the int64 missing value.
    std::vector<std::vector<int64_t>> binSwathOr(const std::vector<std::vector<int64_t>> & flag,
                                                 const std::vector<std::vector<int>> & mask) const {
      int stride;
      fullConfig_.get("binning.stride", stride);
      const int nRows = flag.size();
      const int nCols = flag[0].size();
      const int nLeft = nCols / 2;
      const int nBinRows = (nRows + stride - 1) / stride;
      const int nBinLeft = (nLeft + stride - 1) / stride;
      const int nBinRight = (nCols - nLeft + stride - 1) / stride;

      std::vector<std::vector<int64_t>> binned(nBinRows,
        std::vector<int64_t>(nBinLeft + nBinRight, util::missingValue<int64_t>()));
      for (int bi = 0; bi < nBinRows; bi++) {
        for (int bj = 0; bj < nBinLeft + nBinRight; bj++) {
          // First column and end of the side of the swath for this bin
          const int col0 = (bj < nBinLeft) ? bj * stride : nLeft + (bj - nBinLeft) * stride;
          const int colEnd = (bj < nBinLeft) ? nLeft : nCols;
          int64_t combined = 0;
          bool found = false;
          for (int si = 0; si < stride; si++) {
            for (int sj = 0; sj < stride; sj++) {
              const int row = bi * stride + si;
              const int col = col0 + sj;
              if (row < nRows && col < colEnd && mask[row][col] == 1) {
                combined |= flag[row][col];
                found = true;
              }
            }
          }
          if (found) binned[bi][bj] = combined;
        }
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
  };  // class WaveSwot2Ioda
}  // namespace obsforge
