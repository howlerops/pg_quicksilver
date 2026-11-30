set pagination off
set confirm off
break _ZN6duckdb6Parser10ParseQueryERKNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEE
commands
silent
printf "PARSEQUERY: "
x/s *(char**)$rsi
continue
end
continue
