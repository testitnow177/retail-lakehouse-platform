from pathlib import Path

from src.infrastructure.logger import get_logger



logger = get_logger(__name__)

def validate_file(
	file_path:	str,
	expected_extension: str = ".csv",
) -> None:
    

	"""
    Validate the input file before ingestion.
    
    Args:
		file_path: Path to the input file.
        expected_extension: Expected file extension.
        
    Raises:
	FileNotFoundError:
		If the file does not exist.
        
    ValueError:
		If the file is empty or has invalid extension.
	"""

	# Log validation started
	logger.info(
		"Starting validation for file: %s",
		file_path,
	)

	# Convert string to Path object
	path = Path(file_path)


# --------------------------------------------
	# Validation 1: File Exists
# ---------------------------------------------------


	if not path.exists() or not path.is_file():
		logger.error(
			"File not found: %s",
			file_path,
		)

		raise FileNotFoundError(
			f"File not found: {file_path}"
		)
	

#--------------------------------------------------------------
# Validation 2: File Extension
#----------------------------------------------------------------
	

	if path.suffix.lower() != expected_extension.lower():
		logger.error(
			"Unsupported file extension: %s",
			path.suffix,
		)

		raise ValueError(
			f"Expected {expected_extension}, got {path.suffix}"
	)

#----------------------------------------------------------------
# Validation 3: Empty File
# -----------------------------------------------------------------

	file_size = path.stat().st_size

	if file_size == 0:
		logger.error(
			"File is empty: %s",
			file_path,
		)
		raise ValueError(
			f"Input file is empty: {file_path}"
	)


# Validation successful
	logger.info(
		"File validation completed successfully."
	)































  
    


























































