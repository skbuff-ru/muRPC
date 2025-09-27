" ~/.vimrc
syntax on
filetype plugin indent on

" C++: 4 пробела, без табов
autocmd FileType cpp setlocal tabstop=4 shiftwidth=4 expandtab

" Форматирование через clang-format по =
autocmd FileType cpp setlocal equalprg=clang-format

" Автоматически применять .clang-format из проекта
autocmd BufWritePre *.cpp,*.h,*.hpp execute 'silent !clang-format -i %'
