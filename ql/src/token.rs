//! Token is a lexical token of the QL language.

// pub type Token = i32;

// These are a comprehensive list of QL language tokens.
#[derive(Clone, Copy, PartialEq)]
pub enum Token {
    ILLEGAL,

    // operatorBeg
    // ADD and the following are AgilorQL Operators
    ADD,        // +
    SUB,        // -
    MUL,        // *
    DIV,        // /
    MOD,        // %
    BitwiseAnd, // &
    BitwiseOr,  // |
    BitwiseXor, // ^

    AND, // AND
    OR,  // OR

    EQ,       // =
    NEQ,      // !=
    EQREGEX,  // =~
    NEQREGEX, // !~
    LT,       // <
    LTE,      // <=
    GT,       // >
    GTE,      // >=
              // operatorEnd
}
