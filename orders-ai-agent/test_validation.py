import json

from tools.validation_tools import check_data_completeness

result = check_data_completeness("2026-11-28")

print(json.dumps(result, indent=4))