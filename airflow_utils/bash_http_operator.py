"""
BashHttpOperator instead of SimpleHttpOperator which seems to die/hang for long-running (>10 minute)
Http calls, and never moves forward to later tasks.

With thanks to https://github.com/apache/airflow/discussions/21365#discussioncomment-2122560
"""

import json
from typing import Callable, Dict, Optional

from airflow.exceptions import AirflowSkipException
from airflow.hooks.base import BaseHook
from airflow.operators.bash import BashOperator


class BashHttpOperator(BashOperator):
    def __init__(
        self,
        *,
        http_conn_id: str,  # Reserve
        method: str = "GET",  # Reserve
        endpoint: str,
        data: Optional[Dict] = None,
        env: Optional[Dict[str, str]] = None,
        output_encoding: str = "utf-8",
        skip_exit_code: int = 99,
        err_exit_code: int = 500,
        check_response_callable: Optional[Callable] = None,
        headers: Optional[Dict] = None,
        **kwargs,
    ):
        """
        :param server: BaseServer provide url, port.
        :param endpoint: Url endpoint.
        :param data: A dict data for url.
        :param err_exit_code: Raise exception when this code returned.
        :param err_result_callable: Check response by result data.
        """
        uri = BaseHook.get_connection(http_conn_id).host
        print(BaseHook.get_connection(http_conn_id))
        print(uri)
        data_str, header_str = " ", " "
        if data:
            for k, v in data.items():
                data_str += f'--data-urlencode "{k}={v}" '
        if headers:
            for key, value in headers.items():
                header_str += f' --header "{key}: {value}"'
        self.bash_command = f"curl -X {method} -G -i  {uri}{endpoint}" + data_str + header_str

        super(BashHttpOperator, self).__init__(
            bash_command=self.bash_command,
            env=env,
            output_encoding=output_encoding,
            skip_exit_code=skip_exit_code,
            **kwargs,
        )
        self.err_exit_code = err_exit_code
        self.check_response_callable = check_response_callable

    def execute(self, context):
        env = self.get_env(context)
        result = self.subprocess_hook.run_command(
            command=["bash", "-c", self.bash_command],
            env=env,
            output_encoding=self.output_encoding,
        )
        self.log.info(f"------Status code: {result.exit_code}------")
        if self.skip_exit_code is not None and result.exit_code == self.skip_exit_code:
            raise AirflowSkipException(f"Bash command returned exit code {self.skip_exit_code}. Skipping.")
        elif self.err_exit_code and result.exit_code == self.err_exit_code:
            raise Exception("Internal server error, please check API logs.")
        elif result.exit_code == 56:
            raise Exception(f"Connect to IP failed !!!")
        elif result.exit_code != 0:
            raise Exception("Bash command failed. The command returned a non-zero exit code.")
        res = json.loads(result.output)
        if self.check_response_callable:
            if not self.check_response_callable(res):
                raise Exception(
                    f"Task failed due to param: check_response_callable (check this param and response for detail), response: {res}"
                )
        return res
