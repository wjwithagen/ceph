set(MAX_COMPILE_MEM 3500 CACHE INTERNAL "maximum memory used by each compiling job (in MiB)")
set(MAX_LINK_MEM 4500 CACHE INTERNAL "maximum memory used by each linking job (in MiB)")

# Upstream's 3500/4500 MiB defaults appear tuned against gcc (Ceph's official
# CI and most Linux distro packages use gcc). An initial top -o res -s 1
# sample of clang++ compile jobs on this codebase showed a peak of ~819 MiB,
# but that was a handful of samples, not the full pool under load: at the
# resulting pool depth (26, from 1200 MiB), gstat showed mirror/swap and its
# underlying disks pegged at 100% busy on reads (i.e. actively paging back in,
# not writing out), and top showed most compile jobs sitting in "swread"
# state at <3% WCPU instead of compiling -- real swap thrashing, not a safe
# margin. 1800 MiB is the corrected estimate; revisit with another full-pool
# top/gstat pass if jobs still end up in swread.
if(CMAKE_CXX_COMPILER_ID STREQUAL "Clang" OR CMAKE_CXX_COMPILER_ID STREQUAL "AppleClang")
  set(MAX_COMPILE_MEM 1800 CACHE INTERNAL "maximum memory used by each compiling job (in MiB)" FORCE)
  set(MAX_LINK_MEM 1000 CACHE INTERNAL "maximum memory used by each linking job (in MiB)" FORCE)
endif()

cmake_host_system_information(RESULT _num_cores QUERY NUMBER_OF_LOGICAL_CORES)
cmake_host_system_information(RESULT _total_mem QUERY TOTAL_PHYSICAL_MEMORY)

if(FREEBSD)
  # cmake_host_system_information() can come back empty (not just "0") on
  # FreeBSD if the underlying query is unsupported or fails. math(EXPR ...)
  # treats an empty operand as a hard configure-time error, not a silent
  # zero -- so guard both variables before any math() call ever sees them,
  # and warn loudly instead of failing quietly or aborting the configure.
  if(NOT _num_cores MATCHES "^[0-9]+$")
    message(STATUS "LimitJobs: NUMBER_OF_LOGICAL_CORES query returned '${_num_cores}' "
      "(not a positive integer) -- falling back to 1. Pass -DNINJA_MAX_COMPILE_JOBS= "
      "and -DNINJA_MAX_LINK_JOBS= explicitly to avoid relying on this detection.")
    set(_num_cores 1)
  endif()
  if(NOT _total_mem MATCHES "^[0-9]+$" OR _total_mem EQUAL 0)
    message(STATUS "LimitJobs: TOTAL_PHYSICAL_MEMORY query returned '${_total_mem}' "
      "(not a usable positive integer) -- trying sysctl(hw.physmem) directly.")
    execute_process(
      COMMAND sysctl -n hw.physmem
      OUTPUT_VARIABLE _physmem_bytes
      OUTPUT_STRIP_TRAILING_WHITESPACE
      ERROR_QUIET
      RESULT_VARIABLE _sysctl_result)
    if(_sysctl_result EQUAL 0 AND _physmem_bytes MATCHES "^[0-9]+$" AND NOT _physmem_bytes EQUAL 0)
      math(EXPR _total_mem "${_physmem_bytes} / 1048576")
      message(STATUS "LimitJobs: sysctl(hw.physmem) reports ${_total_mem} MiB -- using that instead.")
    else()
      message(WARNING "LimitJobs: sysctl(hw.physmem) also failed or returned 0 -- "
        "falling back to ${MAX_COMPILE_MEM} MiB (1 compile job). Pass "
        "-DNINJA_MAX_COMPILE_JOBS= and -DNINJA_MAX_LINK_JOBS= explicitly to avoid "
        "relying on this detection.")
      set(_total_mem "${MAX_COMPILE_MEM}")
    endif()
  endif()
endif()

# Reserve headroom for OS/filesystem cache pressure (on FreeBSD in particular,
# ZFS ARC competes for the same RAM and doesn't reliably shrink fast enough
# under sudden build-time memory pressure). Basing the job-count math on 85%
# of detected physical memory rather than the full amount leaves that margin
# without needing a second manually-tuned constant.
math(EXPR _total_mem "${_total_mem} * 85 / 100")

function(setup_ninja_job_pools kind memory_per_job)
  string(TOUPPER "${kind}" upper_kind)
  set(limit NINJA_MAX_${upper_kind}_JOBS)
  if(NOT ${limit})
    math(EXPR jobs "${_total_mem} / ${memory_per_job}")
    if(jobs LESS 1)
      set(jobs 1)
    elseif(jobs GREATER _num_cores)
      set(jobs ${_num_cores})
    endif()
    set(${limit} ${jobs} CACHE STRING
      "Maximum number of concurrent ${kind} jobs for Ninja." FORCE)
    mark_as_advanced(${limit})
  endif()

  math(EXPR heavy_jobs "${${limit}} / 2")
  if(heavy_jobs LESS 1)
    set(heavy_jobs 1)
  endif()
  set_property(GLOBAL APPEND PROPERTY JOB_POOLS
    avg_${kind}_job_pool=${${limit}}
    heavy_${kind}_job_pool=${heavy_jobs})
  set(CMAKE_JOB_POOL_${upper_kind} avg_${kind}_job_pool PARENT_SCOPE)
  set(_heavy_${kind}_jobs ${heavy_jobs} PARENT_SCOPE)
  if(FREEBSD)
    message(STATUS "LimitJobs: ${kind} job pool depth = ${${limit}} "
      "(cores=${_num_cores}, mem=${_total_mem}MiB)")
  endif()
endfunction()

setup_ninja_job_pools(compile ${MAX_COMPILE_MEM})
setup_ninja_job_pools(link ${MAX_LINK_MEM})

# Share CPU threads among heavy links. Apply the same cap in both pools.
math(EXPR _ltrans_jobs "${_num_cores} / ${_heavy_link_jobs}")
if(_ltrans_jobs LESS 1)
  set(_ltrans_jobs 1)
endif()

if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
  # GCC 11 remembers -flto=auto even if a later flag specifies a job count.
  string(TOUPPER "${CMAKE_BUILD_TYPE}" _config)
  foreach(_flags CMAKE_C_FLAGS CMAKE_CXX_FLAGS CMAKE_EXE_LINKER_FLAGS
                 CMAKE_SHARED_LINKER_FLAGS CMAKE_MODULE_LINKER_FLAGS)
    foreach(_var "${_flags}" "${_flags}_${_config}")
      string(REPLACE "-flto=auto" "-flto=${_ltrans_jobs}" ${_var} "${${_var}}")
    endforeach()
  endforeach()
  foreach(_lang C CXX)
    list(TRANSFORM CMAKE_${_lang}_COMPILE_OPTIONS_IPO
      REPLACE "^-flto=auto$" "-flto=${_ltrans_jobs}")
  endforeach()
elseif(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
  # The driver only passes the job count to the linker when LTO is enabled.
  add_link_options("$<$<LINK_LANG_AND_ID:C,Clang,AppleClang>:-flto-jobs=${_ltrans_jobs}>"
                   "$<$<LINK_LANG_AND_ID:CXX,Clang,AppleClang>:-flto-jobs=${_ltrans_jobs}>")
endif()
