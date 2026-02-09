install(
    TARGETS flashmem_exe
    RUNTIME COMPONENT flashmem_Runtime
)

if(PROJECT_IS_TOP_LEVEL)
  include(CPack)
endif()
