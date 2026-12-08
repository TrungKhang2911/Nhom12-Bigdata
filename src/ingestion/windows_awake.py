"""Keep Windows awake while work runs; allow the display to turn off normally."""
from contextlib import contextmanager
import ctypes
from ctypes import wintypes
import sys

@contextmanager
def keep_system_awake():
    if sys.platform != 'win32':
        yield False
        return
    kernel = ctypes.WinDLL('kernel32', use_last_error=True)
    execution_state = kernel.SetThreadExecutionState
    execution_state.argtypes = [wintypes.DWORD]
    execution_state.restype = wintypes.DWORD
    continuous, system_required = 0x80000000, 0x00000001
    if not execution_state(continuous | system_required):
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        yield True
    finally:
        execution_state(continuous)

def main():
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--pid', type=int, required=True, help='Hold awake until this process exits')
    args = parser.parse_args()
    if sys.platform != 'win32':
        parser.error('This process monitor requires Windows')
    kernel = ctypes.WinDLL('kernel32', use_last_error=True)
    kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel.OpenProcess.restype = wintypes.HANDLE
    kernel.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    kernel.WaitForSingleObject.restype = wintypes.DWORD
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel.CloseHandle.restype = wintypes.BOOL
    process = kernel.OpenProcess(0x00100000, False, args.pid)
    if not process:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        with keep_system_awake():
            while True:
                status = kernel.WaitForSingleObject(process, 1000)
                if status == 0:
                    break
                if status != 258:
                    raise ctypes.WinError(ctypes.get_last_error())
    finally:
        kernel.CloseHandle(process)

if __name__ == '__main__':
    main()
