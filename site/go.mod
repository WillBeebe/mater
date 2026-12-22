// The site is its own module so its fonts and pages never travel with
// "go get github.com/WillBeebe/mater", and the library stays free of extras.
module github.com/WillBeebe/mater/site

go 1.25.0

require github.com/WillBeebe/mater v0.1.0

replace github.com/WillBeebe/mater => ../
